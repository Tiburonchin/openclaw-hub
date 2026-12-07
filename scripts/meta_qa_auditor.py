#!/usr/bin/env python3
"""Agente QA Auditor & Autocorrección (OpenClaw Hub — Posgrado UNAC).

Audita respuestas enviadas contra el mensaje real del usuario usando reglas rápidas + IA,
registra los errores en `qa_corrections` (SQLite) y genera una disculpa + respuesta correcta
lista para enviar desde el panel o por CLI.
"""

from __future__ import annotations
import os

import argparse
import json
import pathlib
import re
import subprocess
import sys

HUB = pathlib.Path(os.environ.get("OPENCLAW_HUB_DIR", str(pathlib.Path(__file__).resolve().parent.parent)))
sys.path.insert(0, str(HUB / "scripts"))

import agent_bus as bus
import hub_core as hc
import meta_smart_responder as sr
import model_router as mr

SEND_SCRIPT = str(HUB / "scripts" / "meta_human_send.py")


def init_qa_table() -> None:
    hc.init_db()
    with hc.get_conn() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS qa_corrections (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                contact TEXT NOT NULL,
                user_message TEXT NOT NULL,
                sent_reply TEXT NOT NULL,
                issue_reason TEXT NOT NULL,
                corrected_messages_json TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'PENDING',
                created_at TEXT NOT NULL,
                sent_at TEXT DEFAULT ''
            )
            """
        )


def _deterministic_audit(user_message: str, sent_reply: str) -> str | None:
    u = (user_message or "").lower()
    r = (sent_reply or "").lower()
    if "{'type':" in r or '{"type":' in r:
        return "Fuga de diccionario/JSON crudo en el mensaje enviado."
    is_grad = bool(re.search(r"\b(egresad[oa]s?|obtener\s+mi\s+t[ií]tulo|t[ií]tulo.*f[ií]sic[oa]|diploma\s+f[ií]sic[oa]|grados\s+y\s+t[ií]tulos)\b", u))
    if is_grad and any(k in r for k in ("derecho de inscripción", "inscribirte", "s/. 120", "s/ 120", "s/. 200", "admisión")):
        return "Usuario es egresado consultando por título/diploma, pero se respondió con requisitos/costos de admisión."
    if ("emergencia" in u or "desastres" in u) and ("educación física" in r or "educacion fisica" in r):
        return "Confusión de programa: el usuario consultó por Emergencias y Desastres, pero se respondió sobre Educación Física."
    # Unificar con el Bus de Validaciones (auto_repair=False para detectar defectos ya enviados)
    parts = [p.strip() for p in sent_reply.split("|") if p.strip()] if "|" in sent_reply else [sent_reply]
    val = bus.validate_editorial_and_policy(
        parts,
        channel="meta_inbox",
        user_message=user_message,
        auto_repair=False,
        record_report=False,
    )
    if val["blocked"] and val["errors"]:
        return f"[{val['errors'][0]['rule']}] {val['errors'][0]['detail']}"
    return None


def _llm_audit(user_message: str, sent_reply: str, trace_id: str = "") -> tuple[bool, str]:
    """Auditoría rápida con LLM usando la firma real de model_router (5 args + tupla)."""
    try:
        providers = mr._load_providers()
        if not providers:
            return True, ""
        # Priorizar modelos rápidos Tier 1 de model_router
        candidates = mr._rank_candidates_balanced(
            [
                "groq/openai/gpt-oss-20b",
                "groq/qwen/qwen3-32b",
                "mistral/mistral-small-latest",
                "openrouter/free",
            ]
        )
        sys_prompt = (
            "Eres el Agente QA Auditor de Posgrado UNAC. Evalúa si la RESPUESTA enviada responde "
            "correctamente al MENSAJE del usuario sin confundir programa, facultad, trato formal (usted) ni egresado vs postulante. "
            "Responde SOLO JSON: {\"ok\": true/false, \"reason\": \"motivo breve si ok=false\"}."
        )
        usr_prompt = f"MENSAJE USUARIO: {user_message}\nRESPUESTA ENVIADA: {sent_reply}"
        for spec in candidates[:2]:
            resolved = mr._resolve_model(spec, providers)
            if not resolved:
                continue
            base_url, api_key, model_id = resolved
            txt, tin, tout = mr._call_chat_completion(base_url, api_key, model_id, sys_prompt, usr_prompt, timeout=7.0)
            if not txt:
                continue
            m = re.search(r"\{.*\}", txt, re.S)
            if m:
                data = json.loads(m.group(0))
                ok_flag = bool(data.get("ok", True))
                reason = str(data.get("reason", "")).strip()
                bus.emit_bus_event(
                    "qa_auditor",
                    "qa_audit",
                    "llm_check",
                    "ok" if ok_flag else "flagged",
                    trace_id=trace_id,
                    tokens_in=tin,
                    tokens_out=tout,
                    model_used=spec,
                    payload={"reason": reason[:160]},
                    mirror_legacy_events=False,
                )
                return ok_flag, reason
    except Exception as exc:
        bus.emit_bus_event(
            "qa_auditor",
            "qa_audit",
            "llm_check",
            "error",
            trace_id=trace_id,
            error_code="LLM_AUDIT_ERROR",
            payload={"error": str(exc)[:200]},
            mirror_legacy_events=False,
        )
    return True, ""


def build_apology_correction(contact: str, user_message: str) -> list[str]:
    cat = sr.load_catalog()
    det = sr.detect_program_and_intent(user_message, cat)
    vars_dict = sr.build_response_variations(contact, user_message, det, is_returning=True, within_8min=True)
    base = vars_dict.get("estilo_1_calido_consultivo") or next(iter(vars_dict.values()), [])
    fname = sr.first_name(contact)
    voc = f" {fname}" if fname else ""
    apology = f"Estimado(a){voc}, le pedimos disculpas por la confusión en el mensaje anterior. Le compartimos la información correcta para su consulta."
    if base:
        return mr.postprocess_reply_messages([apology, *base])
    return mr.postprocess_reply_messages([apology, f"Para orientarle de inmediato con su caso, puede escribirnos por WhatsApp al {sr.load_official_whatsapp()}."])


def audit_and_queue(contact: str, user_message: str, sent_reply: str, use_llm: bool = True, trace_id: str = "") -> dict:
    init_qa_table()
    tid = trace_id or bus.new_trace_id("qa")
    reason = _deterministic_audit(user_message, sent_reply)
    if not reason and use_llm:
        ok, llm_reason = _llm_audit(user_message, sent_reply, trace_id=tid)
        if not ok:
            reason = llm_reason or "Inconsistencia detectada por auditoría IA."
    if not reason:
        bus.emit_bus_event("qa_auditor", "qa_audit", contact, "ok", trace_id=tid, mirror_legacy_events=False)
        return {"ok": True, "flagged": False, "trace_id": tid}

    corrected = build_apology_correction(contact, user_message)
    now_iso = hc.now_lima_iso()
    with hc.get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO qa_corrections (contact, user_message, sent_reply, issue_reason, corrected_messages_json, status, created_at)
            VALUES (?, ?, ?, ?, ?, 'PENDING', ?)
            """,
            (contact, user_message, sent_reply, reason, json.dumps(corrected, ensure_ascii=False), now_iso),
        )
        cid = cur.lastrowid
    hc.record_event("qa_auditor", "correction_queued", contact, "flagged", {"id": cid, "reason": reason, "trace_id": tid})
    bus.emit_bus_event("qa_auditor", "qa_audit", contact, "flagged", trace_id=tid, error_code="QA_FLAGGED", payload={"id": cid, "reason": reason})
    return {"ok": True, "flagged": True, "id": cid, "reason": reason, "corrected_messages": corrected, "trace_id": tid}


def list_corrections(limit: int = 20) -> list[dict]:
    init_qa_table()
    with hc.get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM qa_corrections ORDER BY CASE WHEN status='PENDING' THEN 0 ELSE 1 END, id DESC LIMIT ?",
            (limit,),
        ).fetchall()
    out = []
    for r in rows:
        d = dict(r)
        try:
            d["corrected_messages"] = json.loads(d.get("corrected_messages_json") or "[]")
        except Exception:
            d["corrected_messages"] = []
        out.append(d)
    return out


def send_correction(cid: int) -> dict:
    init_qa_table()
    with hc.get_conn() as conn:
        row = conn.execute("SELECT * FROM qa_corrections WHERE id = ?", (cid,)).fetchone()
    if not row:
        return {"ok": False, "error": f"Corrección #{cid} no encontrada"}
    msgs = json.loads(row["corrected_messages_json"])
    cmd = [
        sys.executable,
        SEND_SCRIPT,
        "--contact",
        row["contact"],
        "--mode",
        "inbox",
        "--messages-json",
        json.dumps(msgs, ensure_ascii=False),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
    if res.returncode == 0:
        with hc.get_conn() as conn:
            conn.execute(
                "UPDATE qa_corrections SET status='SENT', sent_at=? WHERE id=?",
                (hc.now_lima_iso(), cid),
            )
        hc.record_event("qa_auditor", "correction_sent", row["contact"], "ok", {"id": cid})
        return {"ok": True, "id": cid, "contact": row["contact"], "sent_messages": msgs}
    return {"ok": False, "id": cid, "error": (res.stderr or res.stdout)[-300:]}


def main() -> int:
    parser = argparse.ArgumentParser(description="Agente QA Auditor & Autocorrección Posgrado UNAC")
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--audit-contact", default="")
    parser.add_argument("--user-message", default="")
    parser.add_argument("--sent-reply", default="")
    parser.add_argument("--no-llm", action="store_true")
    parser.add_argument("--send-correction", type=int, default=0)
    args = parser.parse_args()

    if args.list:
        print(json.dumps({"ok": True, "corrections": list_corrections()}, ensure_ascii=False, indent=2))
        return 0
    if args.audit_contact:
        out = audit_and_queue(args.audit_contact, args.user_message, args.sent_reply, use_llm=not args.no_llm)
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0
    if args.send_correction:
        out = send_correction(args.send_correction)
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0 if out.get("ok") else 1
    parser.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
