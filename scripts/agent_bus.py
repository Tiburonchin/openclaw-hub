#!/usr/bin/env python3
"""Bus Unificado de Eventos, Reportes y Validaciones — OpenClaw Hub v4 (Posgrado UNAC).

Centraliza:
1. Trazabilidad distribuida (`bus_events`) con `trace_id` y `correlation_key` entre
   todos los agentes (Watcher, Pipeline A Inbox, Pipeline B Comentarios, Browser Actor,
   Supervisor v4, QA Auditor y Web-KB/ONNX).
2. Gate determinístico Pre-Envío y Post-Envío (`validate_editorial_and_policy`, 0 tokens)
   que ejecuta 9 reglas editoriales y factuales antes de permitir la inyección en DOM,
   registrando cada dictamen en `validation_reports`.
3. Reportes consolidados (`get_bus_report`) para el panel Mission Control y pruebas E2E.
"""

from __future__ import annotations
import os

import argparse
import datetime as dt
import difflib
import json
import pathlib
import re
import sys
import uuid
from typing import Any

HUB = pathlib.Path(os.environ.get("OPENCLAW_HUB_DIR", str(pathlib.Path(__file__).resolve().parent.parent)))
if str(HUB / "scripts") not in sys.path:
    sys.path.insert(0, str(HUB / "scripts"))

import hub_core as hc

OFFICIAL_PHONE_DEFAULT = os.environ.get("OFFICIAL_PHONE_DEFAULT", "+51 900 000 000")
ALLOWED_URL_HOSTS = ("posgradounac.edu.pe", os.environ.get("ALLOWED_WHATSAPP_HOST", "wa.me/51900000000"), "www.posgradounac.edu.pe")

# Reglas determinísticas de detección de tuteo (viola trato formal de "usted")
_TUTEO_RE = re.compile(
    r"\b("
    r"t[uú]|"
    r"te\s+(?:invitamos|informo|env[ií]o|brindo|interesa|gustar[ií]a|comparto|ayudo|orientamos|atendemos|recomendamos|esperamos|escribo)|"
    r"tu\s+(?:consulta|comentario|inter[eé]s|programa|mensaje|correo|inscripci[oó]n|postulaci[oó]n|proceso|carrera)|"
    r"tus\s+(?:palabras|dudas|consultas|datos|documentos)|"
    r"puedes|tienes|quieres|necesitas|revisa|ingresa|escr[ií]benos\s+si\s+quieres|"
    r"enviarte|proporcionarte|contarte|ayudarte|orientarte|brindarte|inscribirte"
    r")\b",
    re.I,
)

# Frases cliché / AI slop prohibidas
_AI_SLOP_RE = re.compile(
    r"("
    r"en el mundo actual|soluciones integrales|cabe destacar|"
    r"con much[ií]simo gusto|no dudes en|estamos aqu[ií] para ayudarte|"
    r"gracias por comunicarte en este d[ií]a|espero que esta informaci[oó]n te sea de utilidad|"
    r"sin m[aá]s por el momento|quedo atento a tus comentarios"
    r")",
    re.I,
)

# Artefactos técnicos o Markdown no permitido en Messenger/IG/FB
_ARTIFACTS_RE = re.compile(
    r"(\*\*[^*]+\*\*|__[^_]+__|```|`[^`]+`|^\s*#{1,6}\s|\[[^\]]+\]\(https?://|\{'type':|\{\"type\":|<\s*Nombre\s*>|\[DATO\]|Estimado\(a\)\s+Estimado\(a\))",
    re.I | re.M,
)

# Cualquier celular peruano (9 dígitos empezando en 9, con o sin +51)
_PE_MOBILE_RE = re.compile(r"(?<!\d)(?:\+?51[\s\-]?)?(9\d{2}[\s\-]?\d{3}[\s\-]?\d{3})(?!\d)")

# Saludo al inicio de burbuja (para sesión activa <= 8 min)
_GREETING_START_RE = re.compile(
    r"^\s*(?:¡?\s*hola|buen\s+d[ií]a|buenos\s+d[ií]as|buenas\s+tardes|buenas\s+noches|estimad[oa]\(a\)?|le\s+saluda|saludos)\b",
    re.I,
)

_URL_RE = re.compile(r"https?://[^\s<>\"']+", re.I)

# Sustituciones seguras de tuteo -> usted para auto-reparación antes de bloquear
_TUTEO_AUTO_FIXES: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"\b¡?Gracias por tu comentario\b", re.I), "Muchas gracias por su comentario"),
    (re.compile(r"\b¡?Muchas gracias por tus palabras\b", re.I), "Muchas gracias por sus palabras"),
    (re.compile(r"\bTe invitamos a\b", re.I), "Le invitamos a"),
    (re.compile(r"\bte invitamos a\b", re.I), "le invitamos a"),
    (re.compile(r"\bPuedes\b"), "Puede"),
    (re.compile(r"\bpuedes\b"), "puede"),
    (re.compile(r"\bTienes\b"), "Tiene"),
    (re.compile(r"\btienes\b"), "tiene"),
    (re.compile(r"\bRevisa\b"), "Revise"),
    (re.compile(r"\brevisa\b"), "revise"),
    (re.compile(r"\bIngresa\b"), "Ingrese"),
    (re.compile(r"\bingresa\b"), "ingrese"),
    (re.compile(r"\binscribirte\b", re.I), "inscribirse"),
    (re.compile(r"\benviarte\b", re.I), "enviarle"),
    (re.compile(r"\bbrindarte\b", re.I), "brindarle"),
    (re.compile(r"\borientarte\b", re.I), "orientarle"),
    (re.compile(r"\bayudarte\b", re.I), "ayudarle"),
    (re.compile(r"\bproporcionarte\b", re.I), "proporcionarle"),
    (re.compile(r"\bte interesa\b", re.I), "le interesa"),
    (re.compile(r"\bte gustar[ií]a\b", re.I), "le gustaría"),
    (re.compile(r"\btu consulta\b", re.I), "su consulta"),
    (re.compile(r"\btu comentario\b", re.I), "su comentario"),
    (re.compile(r"\btu inter[eé]s\b", re.I), "su interés"),
    (re.compile(r"\btu inscripci[oó]n\b", re.I), "su inscripción"),
    (re.compile(r"\btus dudas\b", re.I), "sus dudas"),
    (re.compile(r"\btus consultas\b", re.I), "sus consultas"),
    (re.compile(r"\bno dudes en\b", re.I), "puede"),
]


def init_bus_tables() -> None:
    """Crea tablas `bus_events` y `validation_reports` de forma idempotente en openclaw_hub.db."""
    hc.init_db()
    with hc.get_conn() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS bus_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts TEXT NOT NULL,
                trace_id TEXT NOT NULL DEFAULT '',
                correlation_key TEXT NOT NULL DEFAULT '',
                agent TEXT NOT NULL,
                stage TEXT NOT NULL,
                target TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL,
                latency_ms REAL NOT NULL DEFAULT 0.0,
                tokens_in INTEGER NOT NULL DEFAULT 0,
                tokens_out INTEGER NOT NULL DEFAULT 0,
                model_used TEXT NOT NULL DEFAULT '',
                error_code TEXT NOT NULL DEFAULT '',
                payload_json TEXT NOT NULL DEFAULT '{}'
            );

            CREATE TABLE IF NOT EXISTS validation_reports (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts TEXT NOT NULL,
                trace_id TEXT NOT NULL DEFAULT '',
                correlation_key TEXT NOT NULL DEFAULT '',
                agent TEXT NOT NULL,
                channel TEXT NOT NULL,
                target TEXT NOT NULL DEFAULT '',
                intent TEXT NOT NULL DEFAULT '',
                passed INTEGER NOT NULL DEFAULT 1,
                blocked INTEGER NOT NULL DEFAULT 0,
                score INTEGER NOT NULL DEFAULT 100,
                errors_json TEXT NOT NULL DEFAULT '[]',
                warnings_json TEXT NOT NULL DEFAULT '[]',
                rules_checked_json TEXT NOT NULL DEFAULT '[]',
                repaired INTEGER NOT NULL DEFAULT 0
            );

            CREATE INDEX IF NOT EXISTS idx_bus_events_ts ON bus_events(ts DESC);
            CREATE INDEX IF NOT EXISTS idx_bus_events_trace ON bus_events(trace_id);
            CREATE INDEX IF NOT EXISTS idx_bus_events_agent_stage ON bus_events(agent, stage);
            CREATE INDEX IF NOT EXISTS idx_val_reports_ts ON validation_reports(ts DESC);
            CREATE INDEX IF NOT EXISTS idx_val_reports_passed ON validation_reports(passed, blocked);
            """
        )
        conn.commit()


def new_trace_id(prefix: str = "trc") -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


def emit_bus_event(
    agent: str,
    stage: str,
    target: str,
    status: str,
    *,
    trace_id: str = "",
    correlation_key: str = "",
    latency_ms: float = 0.0,
    tokens_in: int = 0,
    tokens_out: int = 0,
    model_used: str = "",
    error_code: str = "",
    payload: dict[str, Any] | None = None,
    mirror_legacy_events: bool = True,
) -> int:
    """Emite un evento estructurado al bus SQLite y lo refleja en `events` para Mission Control."""
    init_bus_tables()
    ts = hc.now_lima_iso()
    tid = trace_id or new_trace_id()
    pjson = json.dumps(payload or {}, ensure_ascii=False)[:2000]
    with hc.get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO bus_events (
                ts, trace_id, correlation_key, agent, stage, target, status,
                latency_ms, tokens_in, tokens_out, model_used, error_code, payload_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                ts,
                tid,
                correlation_key,
                agent,
                stage,
                target,
                status,
                round(float(latency_ms or 0.0), 2),
                int(tokens_in or 0),
                int(tokens_out or 0),
                str(model_used or ""),
                str(error_code or ""),
                pjson,
            ),
        )
        event_id = int(cur.lastrowid)
        conn.commit()
    if mirror_legacy_events:
        hc.record_event(
            agent,
            f"bus:{stage}",
            target,
            status,
            {
                "trace_id": tid,
                "correlation_key": correlation_key,
                "error_code": error_code,
                "latency_ms": round(float(latency_ms or 0.0), 1),
                **(payload or {}),
            },
        )
    return event_id


def _normalize_digits(phone: str) -> str:
    digits = re.sub(r"\D", "", phone or "")
    if digits.startswith("51") and len(digits) == 11:
        digits = digits[2:]
    return digits


def _truncate_clean(text: str, max_len: int = 220) -> str:
    """Trunca un texto respetando límites de oración o palabra (nunca corta URLs ni palabras)."""
    s = re.sub(r"\s+", " ", (text or "").strip())
    if len(s) <= max_len:
        return s
    # Intentar cortar en el último punto/interrogación/exclamación dentro del límite
    candidate = s[:max_len]
    last_punct = max(candidate.rfind(". "), candidate.rfind("! "), candidate.rfind("? "))
    if last_punct >= int(max_len * 0.55):
        return candidate[: last_punct + 1].strip()
    # Evitar cortar una URL a la mitad
    last_space = candidate.rfind(" ")
    if last_space > 20:
        candidate = candidate[:last_space].rstrip(" ,;:-")
    if candidate and candidate[-1] not in ".!?":
        candidate += "."
    return candidate


def _repair_message_text(text: str, official_phone: str, channel: str) -> tuple[str, list[str]]:
    """Aplica reparaciones determinísticas seguras a una burbuja individual."""
    fixes: list[str] = []
    s = (text or "").strip()

    # 1. Reparar Markdown [texto](url) -> texto url
    if re.search(r"\[[^\]]+\]\(https?://", s):
        s = re.sub(r"\[([^\]]+)\]\((https?://[^)]+)\)", r"\1 \2", s)
        fixes.append("markdown_link_unwrapped")

    # 2. Quitar negritas/cursivas/código Markdown
    cleaned_md = re.sub(r"\*\*([^*]+)\*\*", r"\1", s)
    cleaned_md = re.sub(r"__([^_]+)__", r"\1", cleaned_md)
    cleaned_md = re.sub(r"`([^`]+)`", r"\1", cleaned_md)
    cleaned_md = re.sub(r"^\s*#{1,6}\s+", "", cleaned_md, flags=re.M)
    if cleaned_md != s:
        s = cleaned_md
        fixes.append("markdown_stripped")

    # 3. Reparar "Estimado(a) Estimado(a)" y comas huérfanas ", !" / ", ."
    dedup_sal = re.sub(r"Estimado\(a\)\s+Estimado\(a\),?", "Estimado(a),", s, flags=re.I)
    dedup_sal = re.sub(r",\s*([.!?])", r"\1", dedup_sal)
    if dedup_sal != s:
        s = dedup_sal
        fixes.append("salutation_fixed")

    # 4. Colapsar duplicado pegado X + X (incluso con espacio intermedio)
    dup_m = re.match(r"^(.{12,}?)\s*\1$", s, flags=re.S)
    if dup_m:
        s = dup_m.group(1).strip()
        fixes.append("inline_duplicate_collapsed")

    # 5. Reemplazar cualquier celular peruano no oficial por el oficial
    official_digits = _normalize_digits(official_phone)
    def _phone_sub(match: re.Match[str]) -> str:
        found_digits = _normalize_digits(match.group(1))
        if found_digits != official_digits:
            fixes.append(f"non_official_phone_replaced:{found_digits}")
            return official_phone
        return match.group(0)
    s = _PE_MOBILE_RE.sub(_phone_sub, s)

    # 6. Auto-reparar tuteos comunes a usted
    for pat, repl in _TUTEO_AUTO_FIXES:
        ns = pat.sub(repl, s)
        if ns != s:
            s = ns
            if "tuteo_repaired" not in fixes:
                fixes.append("tuteo_repaired")

    # 7. Truncado limpio para comentarios públicos (<= 220 chars)
    if channel == "meta_comment" and len(s) > 220:
        s = _truncate_clean(s, max_len=220)
        fixes.append("comment_truncated_cleanly")

    return re.sub(r"\s{2,}", " ", s).strip(), fixes


def validate_editorial_and_policy(
    messages: list[str],
    *,
    channel: str = "meta_inbox",
    intent: str = "",
    user_message: str = "",
    target: str = "",
    within_8min: bool = False,
    official_phone: str = OFFICIAL_PHONE_DEFAULT,
    auto_repair: bool = True,
    trace_id: str = "",
    correlation_key: str = "",
    agent: str = "editorial_gate",
    record_report: bool = True,
) -> dict[str, Any]:
    """Gate Pre-Envío (0 tokens): valida y opcionalmente auto-repara un lote de mensajes.

    Ejecuta las 9 reglas editoriales y factuales:
    1. NO_TUTEO
    2. STANDALONE_URL_WHITELIST
    3. OFFICIAL_PHONE_ONLY
    4. NO_ARTIFACTS
    5. NO_DUPLICATES
    6. SYNTAX_AND_LENGTH
    7. NO_AI_SLOP
    8. SESSION_GREETING_GUARD
    9. INTENT_FACT_CHECK
    """
    rules_checked = [
        "NO_TUTEO",
        "STANDALONE_URL_WHITELIST",
        "OFFICIAL_PHONE_ONLY",
        "NO_ARTIFACTS",
        "NO_DUPLICATES",
        "SYNTAX_AND_LENGTH",
        "NO_AI_SLOP",
        "SESSION_GREETING_GUARD",
        "INTENT_FACT_CHECK",
    ]
    errors: list[dict[str, str]] = []
    warnings: list[dict[str, str]] = []
    repaired_any = False

    working: list[str] = [str(m or "").strip() for m in (messages or []) if str(m or "").strip()]
    if not working:
        errors.append({"rule": "SYNTAX_AND_LENGTH", "detail": "Lote de mensajes vacío."})

    # Paso de auto-reparación segura (si está habilitado)
    repaired_list: list[str] = []
    if auto_repair:
        for msg in working:
            fixed, fixes = _repair_message_text(msg, official_phone, channel)
            if fixes:
                repaired_any = True
                warnings.append({"rule": "AUTO_REPAIR", "detail": ",".join(fixes)})
            if fixed:
                repaired_list.append(fixed)
    else:
        repaired_list = list(working)

    # Desduplicación inter-burbuja en auto-reparación
    if auto_repair and len(repaired_list) > 1:
        deduped: list[str] = []
        for m in repaired_list:
            ml = m.lower()
            is_dup = False
            for prev in deduped:
                if ml == prev.lower() or (len(ml) > 20 and difflib.SequenceMatcher(None, ml, prev.lower()).ratio() >= 0.88):
                    is_dup = True
                    repaired_any = True
                    warnings.append({"rule": "NO_DUPLICATES", "detail": "Burbuja duplicada eliminada."})
                    break
            if not is_dup:
                deduped.append(m)
        repaired_list = deduped

    full_text = " ".join(repaired_list)
    full_lower = full_text.lower()
    official_digits = _normalize_digits(official_phone)

    # Regla 1: NO_TUTEO
    tuteo_hits = _TUTEO_RE.findall(full_text)
    if tuteo_hits:
        errors.append({"rule": "NO_TUTEO", "detail": f"Tuteo detectado: {', '.join(sorted(set(tuteo_hits))[:4])}"})

    # Regla 2: STANDALONE_URL_WHITELIST
    for idx, m in enumerate(repaired_list):
        urls = _URL_RE.findall(m)
        for u in urls:
            u_clean = u.rstrip(".,;:)")
            if not any(host in u_clean.lower() for host in ALLOWED_URL_HOSTS):
                errors.append({"rule": "STANDALONE_URL_WHITELIST", "detail": f"URL fuera de whitelist oficial: {u_clean}"})
            # En meta_inbox, la URL debe ir en burbuja solitaria (sin texto ni punto pegado)
            if channel == "meta_inbox" and m.strip() != u_clean:
                warnings.append({"rule": "STANDALONE_URL_WHITELIST", "detail": f"Burbuja #{idx+1} mezcla texto y URL."})

    # Regla 3: OFFICIAL_PHONE_ONLY
    for match in _PE_MOBILE_RE.finditer(full_text):
        found_digits = _normalize_digits(match.group(1))
        if found_digits != official_digits:
            errors.append({"rule": "OFFICIAL_PHONE_ONLY", "detail": f"Teléfono no oficial detectado: {match.group(0)}"})

    # Regla 4: NO_ARTIFACTS
    art_hit = _ARTIFACTS_RE.search(full_text)
    if art_hit:
        errors.append({"rule": "NO_ARTIFACTS", "detail": f"Artefacto/Markdown detectado: {art_hit.group(0)[:40]}"})

    # Regla 5: NO_DUPLICATES (remanentes)
    for idx, m in enumerate(repaired_list):
        if re.match(r"^(.{12,}?)\s*\1$", m, flags=re.S):
            errors.append({"rule": "NO_DUPLICATES", "detail": f"Duplicado intra-burbuja en #{idx+1}."})
    for i in range(len(repaired_list)):
        for j in range(i + 1, len(repaired_list)):
            a, b = repaired_list[i].lower(), repaired_list[j].lower()
            if a == b or (len(a) > 20 and difflib.SequenceMatcher(None, a, b).ratio() >= 0.88):
                errors.append({"rule": "NO_DUPLICATES", "detail": f"Burbujas #{i+1} y #{j+1} duplicadas."})

    # Regla 6: SYNTAX_AND_LENGTH
    if repaired_list:
        if repaired_list[-1].endswith(":"):
            errors.append({"rule": "SYNTAX_AND_LENGTH", "detail": "Última burbuja termina en dos puntos ':' sin continuación."})
        if channel == "meta_comment" and len(repaired_list[0]) > 235:
            errors.append({"rule": "SYNTAX_AND_LENGTH", "detail": f"Comentario excede límite ({len(repaired_list[0])} chars)."})
        for idx, m in enumerate(repaired_list):
            if m.count("?") > m.count("¿") and not _URL_RE.search(m):
                warnings.append({"rule": "SYNTAX_AND_LENGTH", "detail": f"Posible falta de '¿' en burbuja #{idx+1}."})

    # Regla 7: NO_AI_SLOP
    slop_hit = _AI_SLOP_RE.search(full_text)
    if slop_hit:
        warnings.append({"rule": "NO_AI_SLOP", "detail": f"Frase cliché detectada: '{slop_hit.group(0)}'"})

    # Regla 8: SESSION_GREETING_GUARD
    if within_8min and repaired_list and _GREETING_START_RE.search(repaired_list[0]):
        warnings.append({"rule": "SESSION_GREETING_GUARD", "detail": "Saludo innecesario en sesión activa (<= 8 min)."})

    # Regla 9: INTENT_FACT_CHECK
    u_low = (user_message or "").lower()
    if intent == "TRAMITE_EGRESADO_TITULO" or re.search(r"\b(egresad[oa]|t[ií]tulo\s+f[ií]sico|diploma\s+f[ií]sico|grados\s+y\s+t[ií]tulos)\b", u_low):
        if any(k in full_lower for k in ("derecho de inscripción", "s/. 200", "s/ 200", "s/. 250", "s/ 250", "s/. 120", "s/ 120", "scotiabank")):
            errors.append({"rule": "INTENT_FACT_CHECK", "detail": "Respuesta de admisión/costos enviada a un egresado."})
    if intent == "MODALIDAD_CONSULTA" and "presencial" not in full_lower:
        errors.append({"rule": "INTENT_FACT_CHECK", "detail": "Consulta de modalidad sin confirmar explícitamente modalidad presencial."})
    if re.search(r"\b37\+\s*maestr[ií]as\b", full_lower):
        errors.append({"rule": "INTENT_FACT_CHECK", "detail": "Cifra desactualizada '37+ maestrías' (oficial: 39 maestrías)."})

    # Puntaje de calidad (0-100)
    score = max(0, 100 - (len(errors) * 25) - (len(warnings) * 5))
    blocked = len(errors) > 0
    passed = not blocked

    if record_report:
        init_bus_tables()
        with hc.get_conn() as conn:
            conn.execute(
                """
                INSERT INTO validation_reports (
                    ts, trace_id, correlation_key, agent, channel, target, intent,
                    passed, blocked, score, errors_json, warnings_json, rules_checked_json, repaired
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    hc.now_lima_iso(),
                    trace_id,
                    correlation_key,
                    agent,
                    channel,
                    target,
                    intent,
                    1 if passed else 0,
                    1 if blocked else 0,
                    score,
                    json.dumps(errors, ensure_ascii=False),
                    json.dumps(warnings, ensure_ascii=False),
                    json.dumps(rules_checked, ensure_ascii=False),
                    1 if repaired_any else 0,
                ),
            )
            conn.commit()
        emit_bus_event(
            agent=agent,
            stage="pre_validate",
            target=target or channel,
            status="ok" if passed else "blocked",
            trace_id=trace_id,
            correlation_key=correlation_key,
            error_code=errors[0]["rule"] if errors else "",
            payload={"score": score, "errors": len(errors), "warnings": len(warnings), "repaired": repaired_any},
            mirror_legacy_events=False,
        )

    return {
        "ok": passed,
        "blocked": blocked,
        "score": score,
        "repaired": repaired_any,
        "errors": errors,
        "warnings": warnings,
        "rules_checked": rules_checked,
        "repaired_messages": repaired_list,
    }


def get_bus_report(hours: int = 24, limit: int = 40) -> dict[str, Any]:
    """Genera un reporte consolidado de salud del bus, validaciones y eventos recientes."""
    init_bus_tables()
    since = (dt.datetime.now(hc.LIMA_TZ) - dt.timedelta(hours=hours)).isoformat(timespec="seconds")
    with hc.get_conn() as conn:
        by_agent_stage = [
            dict(r)
            for r in conn.execute(
                """
                SELECT agent, stage, status, COUNT(*) AS count,
                       ROUND(AVG(latency_ms), 1) AS avg_latency_ms,
                       SUM(tokens_in) AS tokens_in, SUM(tokens_out) AS tokens_out
                FROM bus_events
                WHERE ts >= ?
                GROUP BY agent, stage, status
                ORDER BY count DESC
                """,
                (since,),
            ).fetchall()
        ]
        val_summary_row = conn.execute(
            """
            SELECT COUNT(*) AS total,
                   SUM(CASE WHEN passed=1 THEN 1 ELSE 0 END) AS passed,
                   SUM(CASE WHEN blocked=1 THEN 1 ELSE 0 END) AS blocked,
                   SUM(CASE WHEN repaired=1 THEN 1 ELSE 0 END) AS repaired,
                   ROUND(AVG(score), 1) AS avg_score
            FROM validation_reports
            WHERE ts >= ?
            """,
            (since,),
        ).fetchone()
        recent_validations = [
            {
                **dict(r),
                "errors": json.loads(r["errors_json"] or "[]"),
                "warnings": json.loads(r["warnings_json"] or "[]"),
            }
            for r in conn.execute(
                "SELECT * FROM validation_reports ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        ]
        recent_events = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM bus_events ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        ]
    val_summary = dict(val_summary_row) if val_summary_row else {}
    total_v = int(val_summary.get("total") or 0)
    passed_v = int(val_summary.get("passed") or 0)
    val_summary["pass_rate_pct"] = round((passed_v / total_v) * 100.0, 1) if total_v else 100.0
    return {
        "ok": True,
        "window_hours": hours,
        "generated_at": hc.now_lima_iso(),
        "validation_summary": val_summary,
        "by_agent_stage": by_agent_stage,
        "recent_validations": recent_validations,
        "recent_events": recent_events,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Bus Unificado de Eventos y Validaciones — OpenClaw Hub v4")
    parser.add_argument("--report", action="store_true", help="Imprime reporte consolidado en JSON")
    parser.add_argument("--hours", type=int, default=24)
    parser.add_argument("--limit", type=int, default=30)
    args = parser.parse_args()
    init_bus_tables()
    if args.report:
        print(json.dumps(get_bus_report(hours=args.hours, limit=args.limit), ensure_ascii=False, indent=2))
    else:
        print(json.dumps({"ok": True, "tables": ["bus_events", "validation_reports"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
