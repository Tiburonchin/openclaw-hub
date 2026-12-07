#!/usr/bin/env python3
"""Router Multi-Modelo Real para OpenClaw Hub (Groq + NVIDIA + OpenRouter).

Delega cada tarea al agente especializado y al modelo óptimo del banco de APIs
configurado en ~/.openclaw/openclaw.json, con fallback automático, registro
independiente por agente y métricas para el panel de entrenamiento.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import pathlib
import time
import urllib.error
import urllib.request
from typing import Any

HUB = pathlib.Path(os.environ.get("OPENCLAW_HUB_DIR", str(pathlib.Path(__file__).resolve().parent.parent)))
OPENCLAW_JSON = pathlib.Path(os.environ.get("OPENCLAW_HOME", str(pathlib.Path.home() / ".openclaw"))) / "openclaw.json"
ENV_PATH = pathlib.Path(os.environ.get("OPENCLAW_ENV_PATH", str(pathlib.Path.home() / ".config/openclaw/.env")))
AGENTS_MEM_DIR = HUB / "memorias" / "agents"
ERRORS_LOG_DIR = HUB / "memorias" / "errors_log"
LIMA_TZ = dt.timezone(dt.timedelta(hours=-5))

# Mapa de delegación por tipo de tarea -> (agente_especializado, lista_ordenada_de_modelos)
TASK_ROUTING: dict[str, tuple[str, list[str]]] = {
    "answers": (
        "fb_inbox",
        [
            "groq/openai/gpt-oss-20b",
            "groq/qwen/qwen3.8-27b",
            "nvidia/nvidia/nemotron-3.5-lightning-30b-a3b",
            "openrouter/free",
        ],
    ),
    "writing": (
        "writer",
        [
            "groq/qwen/qwen3.8-27b",
            "nvidia/nvidia/nemotron-3.5-lightning-30b-a3b",
            "groq/openai/gpt-oss-120b",
            "groq/openai/gpt-oss-20b",
            "openrouter/free",
        ],
    ),
    "analysis": (
        "researcher",
        [
            "groq/openai/gpt-oss-120b",
            "nvidia/nvidia/nemotron-3.5-lightning-30b-a3b",
            "nvidia/moonshotai/kimi-k3.1-pro",
            "openrouter/free",
        ],
    ),
    "comments": (
        "fb_comments",
        [
            "nvidia/nvidia/nemotron-3.5-lightning-30b-a3b",
            "groq/openai/gpt-oss-20b",
            "openrouter/free",
        ],
    ),
}


def classify_task(message: str, det_category: str = "") -> str:
    low = (message or "").lower()
    if any(k in low for k in ("imagen", "foto", "captura", "pdf", "requisito", "compar", "diferencia", "malla", "plan de estudio", "horario", "modalidad")):
        return "analysis"
    if det_category == "COSTOS_Y_ADMISION" or any(k in low for k in ("costo", "precio", "cuanto", "cuánto", "pago", "tasa", "banco", "scotiabank")):
        return "answers"
    if det_category == "PROGRAMA_ESPECIFICO":
        return "writing"
    return "answers"


def _load_providers() -> dict[str, dict[str, Any]]:
    try:
        oc = json.loads(OPENCLAW_JSON.read_text(encoding="utf-8"))
        return oc.get("models", {}).get("providers", {})
    except Exception:
        return {}


def _load_env_var(var_name: str) -> str:
    if os.environ.get(var_name):
        return os.environ[var_name]
    if ENV_PATH.exists():
        for line in ENV_PATH.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            if k.strip() == var_name:
                return v.strip().strip('"').strip("'")
    return ""


def _extract_api_key(raw_key: Any) -> str:
    if isinstance(raw_key, str):
        return raw_key.strip()
    if isinstance(raw_key, dict):
        env_id = raw_key.get("id") or raw_key.get("name") or raw_key.get("key") or ""
        if env_id:
            return _load_env_var(str(env_id))
    return ""


def _resolve_model(model_spec: str, providers: dict[str, dict[str, Any]]) -> tuple[str, str, str] | None:
    """Convierte 'groq/openai/gpt-oss-20b' o 'openrouter/free' en (base_url, api_key, model_id)."""
    if model_spec == "openrouter/free":
        pcfg = providers.get("openrouter", {})
        key = _extract_api_key(pcfg.get("apiKey"))
        if pcfg.get("baseUrl") and key:
            return pcfg["baseUrl"].rstrip("/"), key, "openrouter/free"
        return None
    if "/" not in model_spec:
        return None
    prov_name, model_id = model_spec.split("/", 1)
    pcfg = providers.get(prov_name, {})
    key = _extract_api_key(pcfg.get("apiKey"))
    if pcfg.get("baseUrl") and key:
        return pcfg["baseUrl"].rstrip("/"), key, model_id
    return None


def _rank_candidates_balanced(candidates: list[str]) -> list[str]:
    """Ordena candidatos por Weighted Round-Robin (menor calls_hour + sin 429 en 5 min)."""
    try:
        import hub_core as hc
        hc.init_db()
        now_ep = hc.now_epoch()
        hour_bucket = dt.datetime.now(LIMA_TZ).strftime("%Y-%m-%dT%H")
        stats: dict[str, tuple[int, int, int]] = {}
        with hc.get_conn() as conn:
            for r in conn.execute("SELECT model_spec, calls_hour, hour_bucket, last_429_epoch, consecutive_errors FROM model_usage_stats").fetchall():
                ch = int(r["calls_hour"]) if r["hour_bucket"] == hour_bucket else 0
                pen = 1 if (now_ep - int(r["last_429_epoch"])) < 300 else 0
                stats[r["model_spec"]] = (pen, int(r["consecutive_errors"]), ch)
        return sorted(candidates, key=lambda m: (stats.get(m, (0, 0, 0))[0], stats.get(m, (0, 0, 0))[1], stats.get(m, (0, 0, 0))[2]))
    except Exception:
        return candidates


def _record_model_stat(model_spec: str, latency_ms: float, tokens_in: int = 0, tokens_out: int = 0, is_429: bool = False, is_error: bool = False) -> None:
    try:
        import hub_core as hc
        hc.init_db()
        prov = model_spec.split("/", 1)[0] if "/" in model_spec else "unknown"
        hour_bucket = dt.datetime.now(LIMA_TZ).strftime("%Y-%m-%dT%H")
        now_iso = hc.now_lima_iso()
        now_ep = hc.now_epoch()
        with hc.get_conn() as conn:
            row = conn.execute("SELECT calls_total, calls_hour, hour_bucket, avg_latency_ms, consecutive_errors, last_429_epoch FROM model_usage_stats WHERE model_spec=?", (model_spec,)).fetchone()
            if row:
                ct = int(row["calls_total"]) + 1
                ch = (int(row["calls_hour"]) + 1) if row["hour_bucket"] == hour_bucket else 1
                avg_l = round((float(row["avg_latency_ms"]) * (ct - 1) + latency_ms) / ct, 1)
                ce = (int(row["consecutive_errors"]) + 1) if is_error else 0
                l429 = now_ep if is_429 else int(row["last_429_epoch"])
                conn.execute(
                    "UPDATE model_usage_stats SET calls_total=?, calls_hour=?, hour_bucket=?, tokens_in=tokens_in+?, tokens_out=tokens_out+?, avg_latency_ms=?, last_429_epoch=?, consecutive_errors=?, updated_at=? WHERE model_spec=?",
                    (ct, ch, hour_bucket, tokens_in, tokens_out, avg_l, l429, ce, now_iso, model_spec),
                )
            else:
                conn.execute(
                    "INSERT INTO model_usage_stats(model_spec, provider, calls_total, calls_hour, hour_bucket, tokens_in, tokens_out, avg_latency_ms, last_429_epoch, consecutive_errors, updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    (model_spec, prov, 1, 1, hour_bucket, tokens_in, tokens_out, round(latency_ms, 1), now_ep if is_429 else 0, 1 if is_error else 0, now_iso),
                )
            conn.commit()
    except Exception:
        pass


def enforce_official_phone(text: str) -> str:
    """Reemplaza cualquier celular peruano distinto al oficial por el configurado en config/meta_business.json."""
    import re
    official = os.environ.get("OFFICIAL_PHONE_DEFAULT", "+51 900 000 000")
    try:
        cfg = json.loads((HUB / "config" / "meta_business.json").read_text(encoding="utf-8"))
        ws = cfg.get("whatsapp_oficial")
        if isinstance(ws, list) and ws:
            official = str(ws[0]).strip()
        elif isinstance(ws, str) and ws.strip():
            official = ws.strip()
    except Exception:
        pass
    official_digits = re.sub(r"\D", "", official)
    if official_digits.startswith("51") and len(official_digits) == 11:
        official_digits = official_digits[2:]

    s = str(text or "")
    def _replace_mobile(match: re.Match[str]) -> str:
        raw_num = match.group(1)
        digits = re.sub(r"\D", "", raw_num)
        if digits.startswith("51") and len(digits) == 11:
            digits = digits[2:]
        if digits != official_digits:
            return official
        return match.group(0)

    s = re.sub(r"(?<!\d)(?:\+?51[\s\-]?)?(9\d{2}[\s\-]?\d{3}[\s\-]?\d{3})(?!\d)", _replace_mobile, s)
    # Reemplazar también variantes separadas por barra con duplicado del oficial
    s = re.sub(rf"{re.escape(official)}\s*/\s*{re.escape(official)}", official, s)
    return s


def is_echo_or_low_value(reply_parts: list[str], user_message: str) -> bool:
    """Detecta si el modelo hizo eco de la pregunta del usuario (caso Sergio Medina) o devolvió respuesta vacía."""
    import difflib, re
    joined = " ".join(reply_parts).strip()
    if len(joined) < 25:
        return True
    u_norm = re.sub(r"[^\w\sáéíóúñ]", "", (user_message or "").lower()).strip()
    r_norm = re.sub(r"[^\w\sáéíóúñ]", "", joined.lower()).strip()
    if not u_norm:
        return False
    # Si la pregunta completa del usuario (>20 chars) aparece casi literal dentro de la respuesta
    u_core = re.sub(r"^(buenos dias|buenas tardes|buenas noches|hola|buen dia)\s+", "", u_norm).strip()
    if len(u_core) >= 18 and u_core in r_norm and len(r_norm) < len(u_core) + 95:
        return True
    ratio = difflib.SequenceMatcher(None, u_norm, r_norm).ratio()
    if ratio >= 0.52:
        return True
    return False


IMPECCABLE_SKILL_PATH = HUB / "skills" / "impeccable-conversational-copy" / "SKILL.md"
_SKILL_CACHE: tuple[float, str] = (0.0, "")


def load_impeccable_copy_skill() -> str:
    """Carga en tiempo real las directivas editoriales de la skill impeccable-conversational-copy."""
    global _SKILL_CACHE
    fallback = (
        "ESTÁNDAR EDITORIAL IMPECCABLE: español formal (usted), natural y directo como asesor humano; "
        "sin límite rígido de mensajes (adapta el número de burbujas a la consulta, separadas por '---'); "
        "todo enlace https://... va SIEMPRE en su propia burbuja solitaria y luego continúa la respuesta si corresponde; "
        "cero relleno, cero repeticiones y sin markdown."
    )
    try:
        if IMPECCABLE_SKILL_PATH.exists():
            mtime = IMPECCABLE_SKILL_PATH.stat().st_mtime
            if _SKILL_CACHE[0] == mtime and _SKILL_CACHE[1]:
                return _SKILL_CACHE[1]
            raw = IMPECCABLE_SKILL_PATH.read_text(encoding="utf-8")
            start_tag = "<!-- OPENCLAW_RUNTIME_RULES_START -->"
            end_tag = "<!-- OPENCLAW_RUNTIME_RULES_END -->"
            if start_tag in raw and end_tag in raw:
                rules = raw.split(start_tag, 1)[1].split(end_tag, 1)[0].strip()
                if rules:
                    _SKILL_CACHE = (mtime, rules)
                    return rules
    except Exception:
        pass
    return fallback


def is_standalone_url(text: str) -> bool:
    import re
    return bool(re.match(r"^https?://\S+$", (text or "").strip()))


def _clean_text_before_link(prefix: str) -> str:
    """Ajusta el texto inmediatamente anterior a un enlace solitario para que suene natural."""
    import re
    s = re.sub(r"\s+", " ", (prefix or "")).strip()
    if not s:
        return ""
    # Manejar verbos con preposición "a" ("ingrese a", "acceda a") sin producir "ingrese en el..."
    s = re.sub(r"\b(ingrese|acceda|dir[ií]jase)\s+a\s*:?\s*$", r"\1 al siguiente enlace:", s, flags=re.IGNORECASE)
    # Si termina en preposición o conector suelto ("en", "en:", "a través de", etc.)
    s = re.sub(r"\s+(en|por|desde|mediante|en\s+el\s+enlace|en\s+el\s+siguiente\s+enlace|a\s+trav[eé]s\s+de)\s*:?\s*$", " en el siguiente enlace:", s, flags=re.IGNORECASE)
    s = re.sub(r"\s+a\s*:?\s*$", " al siguiente enlace:", s, flags=re.IGNORECASE)
    s = re.sub(r"\s+aqu[ií]\s*\.?\s*$", " aquí:", s, flags=re.IGNORECASE)
    s = re.sub(r"[,;\-–—]+\s*$", ":", s)
    if not s.endswith((":", ".", "!", "?")):
        s += ":"
    return s.strip()


def _clean_text_after_link(suffix: str) -> str:
    """Limpia el texto posterior a un enlace para que continúe de forma natural en la siguiente burbuja."""
    import re
    s = re.sub(r"\s+", " ", (suffix or "")).strip()
    s = re.sub(r"^[\.,;:\-–—\)\]]+\s*", "", s).strip()
    if not s:
        return ""
    if re.match(r"^(o|u)\s+", s, flags=re.IGNORECASE):
        rest = re.sub(r"^(o|u)\s+", "", s, flags=re.IGNORECASE).strip()
        if rest:
            # Solo anteponer "También puede" si sigue un verbo en infinitivo (-ar, -er, -ir)
            first_word = rest.split()[0].lower()
            if re.match(r"^[a-záéíóúñ]+(ar|er|ir)(se|le|nos)?$", first_word):
                s = f"También puede {rest[0].lower() + rest[1:]}"
            else:
                s = f"También {rest[0].lower() + rest[1:]}"
    elif re.match(r"^(y|e)\s+", s, flags=re.IGNORECASE):
        rest = re.sub(r"^(y|e)\s+", "", s, flags=re.IGNORECASE).strip()
        if rest:
            first_word = rest.split()[0].lower()
            if re.match(r"^[a-záéíóúñ]+(ar|er|ir)(se|le|nos)?$", first_word):
                s = f"Asimismo, puede {rest[0].lower() + rest[1:]}"
            else:
                s = f"Asimismo, {rest[0].lower() + rest[1:]}"
    if s and s[0].islower():
        s = s[0].upper() + s[1:]
    return s.strip()


def split_standalone_links(messages: list[str]) -> list[str]:
    """Garantiza que toda URL salga en su propio mensaje solitario, manteniendo la continuación natural."""
    import re
    url_re = re.compile(r"https?://[^\s<>\"']+")
    out: list[str] = []

    for msg in messages:
        text = re.sub(r"\s+", " ", str(msg or "")).strip()
        if not text:
            continue
        matches = list(url_re.finditer(text))
        if not matches:
            out.append(text)
            continue

        # Si el mensaje ya es una URL solitaria (con posible puntuación final pegada)
        if len(matches) == 1 and matches[0].start() == 0:
            raw_url = matches[0].group(0)
            clean_url = raw_url.rstrip(".,;:)]}>")
            trailing = text[matches[0].end() :].strip()
            if not trailing or all(ch in ".,;:)]}>" for ch in trailing):
                out.append(clean_url)
                continue

        cursor = 0
        for idx, m in enumerate(matches):
            raw_url = m.group(0)
            clean_url = raw_url.rstrip(".,;:)]}>")
            before = text[cursor : m.start()].strip()
            if before:
                cleaned_before = _clean_text_after_link(before) if idx > 0 else before
                cleaned_before = _clean_text_before_link(cleaned_before)
                if cleaned_before:
                    out.append(cleaned_before)
            out.append(clean_url)
            cursor = m.end()

        after = text[cursor:].strip()
        if after:
            cleaned_after = _clean_text_after_link(after)
            if cleaned_after:
                out.append(cleaned_after)

    return out


def sanitize_human_reply(text: str) -> str:
    """Elimina fugas JSON/dict, Markdown, teléfonos no oficiales, repeticiones intra-burbuja y espacios sobrantes."""
    import re
    s = str(text or "").strip()
    # Quitar cercas de código markdown ```json ... ```
    s = re.sub(r"^```[a-zA-Z]*\s*|\s*```$", "", s, flags=re.S).strip()
    if s.startswith("{") and ("'text'" in s or '"text"' in s):
        m = re.search(r"['\"]text['\"]\s*:\s*['\"](.+?)['\"](?:\s*[,}])", s, flags=re.S)
        if m:
            s = m.group(1).strip()
    if is_standalone_url(s):
        return s.rstrip(".,;:)]}>")
    # Desenvolver enlaces Markdown [texto](https://...) antes de separar URLs
    s = re.sub(r"\[([^\]]+)\]\((https?://[^)]+)\)", r"\1 \2", s)
    # Quitar encabezados, viñetas/numeración, negritas, cursivas y backticks Markdown
    s = re.sub(r"^\s*#{1,6}\s+", "", s, flags=re.M)
    s = re.sub(r"^[\-\*\•\d\)\.]+\s+", "", s).strip().strip('"').strip("'")
    s = re.sub(r"\*\*(.*?)\*\*", r"\1", s)
    s = re.sub(r"__(.*?)__", r"\1", s)
    s = re.sub(r"(?<!\w)\*([^*]+)\*(?!\w)", r"\1", s)
    s = re.sub(r"`([^`]+)`", r"\1", s)
    s = re.sub(r"\b(Maestr[ií]a|Doctorado|Especialidad)\s+\1\b", r"\1", s, flags=re.IGNORECASE)
    s = enforce_official_phone(s)
    s = re.sub(r"\s+", " ", s).strip()
    # Detectar y colapsar texto duplicado pegado (txt + txt) con o sin espacio intermedio
    dup_m = re.match(r"^(.{12,}?)\s*\1$", s, flags=re.S | re.I)
    if dup_m:
        s = dup_m.group(1).strip()
    # Detectar oraciones duplicadas consecutivas dentro de la misma burbuja
    sents = [p.strip() for p in re.split(r"(?<=[.!?])\s+", s) if p.strip()]
    dedup_sents: list[str] = []
    seen_s: set[str] = set()
    for sent in sents:
        key = sent.lower()
        if key not in seen_s:
            seen_s.add(key)
            dedup_sents.append(sent)
    return " ".join(dedup_sents).strip()


def postprocess_reply_messages(parts: list[str], max_bubbles: int | None = None) -> list[str]:
    """Postprocesamiento editorial Impeccable: enlaces en mensaje solitario, sin límite rígido y sin duplicados."""
    import difflib, re

    # 1. Separar cualquier enlace en su propia burbuja solitaria y luego sanear cada fragmento
    expanded = split_standalone_links(parts)
    cleaned: list[str] = []
    for raw in expanded:
        p = sanitize_human_reply(raw)
        if not p:
            continue
        # Evitar burbujas duplicadas o casi idénticas entre sí
        if any(
            p.lower() == prev.lower()
            or (not is_standalone_url(p) and not is_standalone_url(prev) and difflib.SequenceMatcher(None, p.lower(), prev.lower()).ratio() >= 0.85)
            for prev in cleaned
        ):
            continue
        cleaned.append(p)

    # 2. Si el ÚLTIMO mensaje (sin URL siguiente) termina abruptamente en ":", limpiar solo la cláusula truncada
    while cleaned and cleaned[-1].endswith(":"):
        sents = [x.strip() for x in re.split(r"(?<=[.!?])\s+", cleaned[-1]) if x.strip() and not x.strip().endswith(":")]
        if sents:
            cleaned[-1] = " ".join(sents).strip()
            break
        cleaned.pop()

    # 3. Adaptativo sin tope rígido (solo guarda técnica anti-loop de 12 si el caller no pide max_bubbles)
    cap = max_bubbles if (max_bubbles is not None and max_bubbles > 0) else 12
    return cleaned[:cap]


def _call_chat_completion(base_url: str, api_key: str, model_id: str, system_prompt: str, user_prompt: str, timeout: float = 9.0) -> tuple[str, int, int]:
    url = f"{base_url}/chat/completions"
    payload = {
        "model": model_id,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
        "temperature": 0.35,
        "max_tokens": 600,
    }
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
            "User-Agent": "OpenClaw-Router/2.1",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8"))
        choices = data.get("choices", [])
        if not choices:
            raise ValueError("Respuesta vacía del modelo")
        content = (choices[0].get("message", {}).get("content") or "").strip()
        if not content:
            raise ValueError("Contenido vacío del modelo")
        usage = data.get("usage") or {}
        return content, int(usage.get("prompt_tokens") or 0), int(usage.get("completion_tokens") or 0)


def _log_routing(agent: str, category: str, target: str, model_used: str, result: str, duration_sec: float, error_code: str = "", tokens_in: int = 0, tokens_out: int = 0) -> None:
    now_iso = dt.datetime.now(LIMA_TZ).isoformat(timespec="seconds")
    entry = {
        "timestamp": now_iso,
        "agent": agent,
        "action": "model_delegation",
        "target": target,
        "result": result,
        "model_used": model_used,
        "model_type": model_used,
        "category": category,
        "tokens_in": tokens_in,
        "tokens_out": tokens_out,
        "duration_seconds": round(duration_sec, 2),
    }
    if error_code:
        entry["error_code"] = error_code
    try:
        adir = AGENTS_MEM_DIR / agent
        adir.mkdir(parents=True, exist_ok=True)
        with (adir / "action_log.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except Exception:
        pass
    try:
        cdir = ERRORS_LOG_DIR / (category if category in ("writing", "analysis", "answers", "system") else "system")
        cdir.mkdir(parents=True, exist_ok=True)
        with (cdir / "action_log.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except Exception:
        pass


def route_and_generate_reply(
    contact_name: str,
    user_message: str,
    facts: dict[str, Any],
    fallback_messages: list[str],
    is_returning: bool = False,
    within_8min: bool = False,
) -> dict[str, Any]:
    """Delega al agente y modelo óptimo según el tipo de mensaje y genera mensajes cortos, fluidos y formales (usted) con enlaces en burbuja solitaria."""
    category = classify_task(user_message, facts.get("categoria", ""))
    agent, model_chain = TASK_ROUTING.get(category, TASK_ROUTING["answers"])
    providers = _load_providers()

    lima_hour = dt.datetime.now(LIMA_TZ).hour
    saludo_hora = "Buenos días" if 5 <= lima_hour < 12 else ("Buenas tardes" if 12 <= lima_hour < 19 else "Buenas noches")

    impeccable_rules = load_impeccable_copy_skill()
    session_rule = (
        "Sesión activa (<8 min): NO saludes ni te presentes; responde directo al punto."
        if within_8min
        else (
            f"Contacto recurrente (>8 min): usa un saludo formal breve coherente con la hora de Lima ('{saludo_hora}') o 'Estimado(a) <Nombre>,' si aplica."
            if is_returning
            else f"Primer contacto: saludo formal y breve acorde a la hora de Lima ('{saludo_hora}, <Nombre>.'), sin párrafos de bienvenida artificiales."
        )
    )

    system_prompt = (
        "Eres el asesor institucional de la Escuela de Posgrado de la Universidad Nacional del Callao (UNAC, Perú).\n"
        f"{impeccable_rules}\n"
        "REGLAS FACTUALES OFICIALES:\n"
        "- Modalidad: si consultan por modalidad (a distancia, virtual o presencial), responde directamente que los programas de posgrado de la UNAC se dictan de manera presencial en sus sedes.\n"
        "- Trámites de egresados: si el usuario ya es egresado o pide constancia/título/diploma (categoria='TRAMITE_EGRESADO_TITULO'), indícale que el trámite se gestiona directamente en la Unidad de Posgrado de su Facultad y bríndale el WhatsApp oficial +51 900 000 000; NUNCA des costos ni requisitos de admisión.\n"
        "- Áreas no ofrecidas: la UNAC NO cuenta con Derecho, Medicina Humana, Psicología, Arquitectura, Odontología, Veterinaria, Obstetricia, Farmacia, Nutrición ni Comunicación. Si consultan por una de ellas (categoria='AREA_NO_OFRECIDA'), indícalo con cortesía, comparte el catálogo oficial en su propia burbuja solitaria (https://posgradounac.edu.pe/programas/programas.php) y ofrece ayuda por si le interesa otra área.\n"
        "- Facultades oficiales UNAC: Ciencias de la Salud/Enfermería (FCS), FIIS, FIPA, FIEE, FCC, FCE, FCA, FIQ, FCED, FIME, FIARN y FCNM.\n"
        "- Cronograma 2026-B (SOLO si preguntan por fechas, inicio o admisión): postulación en línea del 01 de junio al 10 de agosto de 2026, evaluación 19-20 de agosto, matrícula 24-26 de agosto e inicio de clases 01 de septiembre de 2026 (compartir https://posgradounac.edu.pe/INSCRIPCION/ en burbuja solitaria).\n"
        "- WhatsApp oficial único: +51 900 000 000.\n"
        f"- Contexto de sesión: {session_rule}"
    )
    user_prompt = (
        f"Contacto: {contact_name}\n"
        f"Mensaje del postulante: {user_message}\n"
        f"Datos oficiales verificados:\n{json.dumps(facts, ensure_ascii=False)}"
    )

    t0 = time.monotonic()
    last_err = ""
    ranked_chain = _rank_candidates_balanced(model_chain)
    for model_spec in ranked_chain:
        resolved = _resolve_model(model_spec, providers)
        if not resolved:
            continue
        base_url, api_key, model_id = resolved
        t_call = time.monotonic()
        try:
            raw, tin, tout = _call_chat_completion(base_url, api_key, model_id, system_prompt, user_prompt, timeout=11.0)
            raw_parts = [p for p in raw.split("---") if p.strip()]
            if not raw_parts:
                raw_parts = [p for p in raw.splitlines() if p.strip()]
            parts = postprocess_reply_messages(raw_parts)
            if parts and is_echo_or_low_value(parts, user_message):
                last_err = f"ECHO_OR_LOW_VALUE_REJECTED ({model_spec})"
                _record_model_stat(model_spec, (time.monotonic() - t_call) * 1000.0, tin, tout, is_429=False, is_error=True)
                continue
            if parts:
                dur = time.monotonic() - t0
                _record_model_stat(model_spec, (time.monotonic() - t_call) * 1000.0, tin, tout, is_429=False, is_error=False)
                _log_routing(agent, category, contact_name, model_spec, "OK", dur, tokens_in=tin, tokens_out=tout)
                return {
                    "ok": True,
                    "agent": agent,
                    "category": category,
                    "model_used": model_spec,
                    "tokens_in": tin,
                    "tokens_out": tout,
                    "llm_generated": True,
                    "duration_sec": round(dur, 2),
                    "messages": parts,
                }
        except Exception as exc:
            last_err = str(exc)[:120]
            is_429 = ("429" in last_err) or ("rate" in last_err.lower())
            _record_model_stat(model_spec, (time.monotonic() - t_call) * 1000.0, 0, 0, is_429=is_429, is_error=True)
            continue

    dur = time.monotonic() - t0
    _log_routing(agent, category, contact_name, model_chain[0], "FALLBACK", dur, error_code="LLM_FALLBACK")
    clean_fallback = postprocess_reply_messages(fallback_messages) or fallback_messages
    return {
        "ok": True,
        "agent": agent,
        "category": category,
        "model_used": f"fallback:{model_chain[0]}",
        "llm_generated": False,
        "error": last_err,
        "duration_sec": round(dur, 2),
        "messages": clean_fallback,
    }
