#!/usr/bin/env python3
"""Supervisor Autorregulador v4 para Control Total de Meta Business Suite.

- Camino feliz (happy path): 0 tokens, <5 ms.
- Ante fallos DOM / Rate-Limit:
  1. Clasificación determinista (HEADER_MISMATCH, NOT_FOUND, BUBBLE_NOT_SEEN, SESSION_EXPIRED, RATE_LIMIT, BROWSER_DOWN).
  2. Circuit Breaker por contacto: máximo 3 intentos con backoff exponencial (2m -> 10m -> 30m).
     Al 3.er fallo transiciona a MANUAL_REVIEW (evitando bucles infinitos attempts=7+).
  3. Diagnóstico IA ligero (groq-20b / lightning) únicamente cuando el error es UNKNOWN_DOM_ERROR.
  4. Pacing adaptativo: calcula el multiplicador de pausa según la tasa de error reciente en outbox.
"""

from __future__ import annotations
import os

import datetime as dt
import json
import sys
from typing import Any

import hub_core as hc
import model_router as mr

MAX_ATTEMPTS = 3
BACKOFF_MINUTES = (2, 10, 30)


def classify_dom_error(error_msg: str) -> str:
    """Clasifica determinísticamente (0 tokens) el código de error de Meta DOM / Browser."""
    low = (error_msg or "").lower()
    if "header_mismatch" in low:
        return "HEADER_MISMATCH"
    if "not_found" in low or "author_not_visible" in low:
        return "NOT_FOUND"
    if "bubble_not_seen" in low or "no apareció en las burbujas" in low:
        return "BUBBLE_NOT_SEEN"
    if "no_safe_box" in low or "wrong_url" in low or "aislamiento_abortado" in low:
        return "DOM_ISOLATION_GUARD"
    if "rate limit" in low or "429" in low or "cooldown" in low:
        return "RATE_LIMIT"
    if "couldn't connect" in low or "timeout" in low or "connection refused" in low:
        return "BROWSER_UNAVAILABLE"
    if "login" in low or "checkpoint" in low or "session" in low:
        return "SESSION_EXPIRED"
    return "UNKNOWN_DOM_ERROR"


def _diagnose_unknown_with_ai(contact: str, channel: str, error_msg: str) -> str:
    """Usa groq-20b / lightning (Tier 1 baja latencia) solo si el error es desconocido."""
    providers = mr._load_providers()
    chain = ["groq/openai/gpt-oss-20b", "nvidia/nvidia/nemotron-3.5-lightning-30b-a3b"]
    sys_p = (
        "Eres el Supervisor Técnico de OpenClaw Meta. Clasifica el error de automatización en una sola etiqueta "
        "(DOM_CHANGED, THREAD_ARCHIVED, SESSION_ISSUE, TRANSIENT_LAG) seguida de ':' y una recomendación de máximo 12 palabras."
    )
    usr_p = f"Canal: {channel} | Contacto: {contact} | Error: {error_msg[:240]}"
    for spec in chain:
        resolved = mr._resolve_model(spec, providers)
        if not resolved:
            continue
        base_url, api_key, model_id = resolved
        try:
            content, tin, tout = mr._call_chat_completion(base_url, api_key, model_id, sys_p, usr_p, timeout=5.0)
            mr._record_model_stat(spec, 350.0, tin, tout, is_429=False, is_error=False)
            return content.strip().replace("\n", " ")[:180]
        except Exception:
            continue
    return "TRANSIENT_LAG: Reintentar con backoff o revisar selector en Meta Business Suite."


def _sync_leads_memoria_from_db() -> int:
    """Sincroniza el estado real de leads en SQLite hacia memorias/leads_memoria.json para evitar que el escáner pise MANUAL_REVIEW / RESPONDIDO."""
    import pathlib

    mem_path = pathlib.Path(os.path.join(os.path.expanduser("~"), "Proyectos/openclaw-hub/memorias/leads_memoria.json"))
    if not mem_path.exists():
        return 0
    try:
        mem = json.loads(mem_path.read_text(encoding="utf-8"))
    except Exception:
        return 0

    hc.init_db()
    with hc.get_conn() as conn:
        db_map = {
            r["nombre_key"]: dict(r)
            for r in conn.execute(
                "SELECT nombre_key, estado_chat, pendiente, requiere_asistencia_especializada, motivo_escalado, respuesta_enviada FROM leads"
            ).fetchall()
        }

    updated = 0
    for ld in mem.get("leads", []):
        k = hc.norm_key(ld.get("nombre", ""))
        dbr = db_map.get(k)
        if not dbr:
            continue
        changed = False
        for field in ("estado_chat", "pendiente", "requiere_asistencia_especializada", "motivo_escalado", "respuesta_enviada"):
            if dbr.get(field) and ld.get(field) != dbr.get(field):
                ld[field] = dbr[field]
                changed = True
        if changed:
            updated += 1

    # Eliminar secciones legacy de comentarios congeladas si existen
    for legacy_key in ("comentarios", "comentarios_post_activo"):
        if legacy_key in mem:
            mem.pop(legacy_key, None)
            updated += 1

    if updated > 0:
        mem_path.write_text(json.dumps(mem, ensure_ascii=False, indent=2), encoding="utf-8")
    return updated


def evaluate_failure_and_regulate(
    idempotency_key: str,
    channel: str,
    target: str,
    error_msg: str,
    max_attempts: int = MAX_ATTEMPTS,
) -> dict[str, Any]:
    """Evalúa un fallo de envío, aplica circuit breaker / backoff en outbox y sincroniza leads/fb_comments si pasa a MANUAL_REVIEW."""
    hc.init_db()
    code = classify_dom_error(error_msg)
    ai_note = ""
    if code == "UNKNOWN_DOM_ERROR":
        ai_note = _diagnose_unknown_with_ai(target, channel, error_msg)

    with hc.get_conn() as conn:
        row = conn.execute(
            "SELECT attempts, payload_json FROM outbox WHERE idempotency_key=?", (idempotency_key,)
        ).fetchone()
        attempts = int(row["attempts"]) if row else 1
        payload_raw = row["payload_json"] if row else "{}"

    now = dt.datetime.now(hc.LIMA_TZ)
    now_iso = now.isoformat(timespec="seconds")
    full_err = f"[{code}] {error_msg.strip()}"
    if ai_note:
        full_err = f"{full_err} | IA: {ai_note}"

    if attempts >= max_attempts or code == "SESSION_EXPIRED":
        new_status = "MANUAL_REVIEW"
        next_retry = ""
        hc.outbox_mark(idempotency_key, new_status, error=full_err, error_code=code, next_retry_at="")
        if channel in ("meta_inbox", "inbox"):
            with hc.get_conn() as conn:
                conn.execute(
                    "UPDATE leads SET requiere_asistencia_especializada='SI', motivo_escalado=?, pendiente='NO', estado_chat='MANUAL_REVIEW' WHERE nombre_key=?",
                    (full_err[:200], hc.norm_key(target)),
                )
                conn.commit()
            _sync_leads_memoria_from_db()
        elif channel in ("meta_comment", "comment"):
            c_hash = ""
            try:
                c_hash = str(json.loads(payload_raw or "{}").get("comment_hash") or "")
            except Exception:
                pass
            with hc.get_conn() as conn:
                if c_hash:
                    conn.execute(
                        "UPDATE fb_comments SET status='MANUAL_REVIEW', processed_at=? WHERE comment_hash=?",
                        (now_iso, c_hash),
                    )
                else:
                    conn.execute(
                        "UPDATE fb_comments SET status='MANUAL_REVIEW', processed_at=? WHERE LOWER(autor)=LOWER(?) AND status IN ('PENDING','DRAFTED')",
                        (now_iso, target.strip()),
                    )
                conn.commit()
        hc.record_event(
            "supervisor_v4",
            "circuit_breaker_tripped",
            target,
            "manual_review",
            {"attempts": attempts, "error_code": code, "channel": channel},
        )
    else:
        new_status = "RETRY_WAIT"
        backoff_min = BACKOFF_MINUTES[min(attempts - 1, len(BACKOFF_MINUTES) - 1)]
        next_retry = (now + dt.timedelta(minutes=backoff_min)).isoformat(timespec="seconds")
        hc.outbox_mark(idempotency_key, new_status, error=full_err, error_code=code, next_retry_at=next_retry)
        hc.record_event(
            "supervisor_v4",
            "scheduled_retry",
            target,
            "retry_wait",
            {"attempts": attempts, "error_code": code, "next_retry_at": next_retry},
        )

    return {
        "idempotency_key": idempotency_key,
        "target": target,
        "attempts": attempts,
        "error_code": code,
        "new_status": new_status,
        "next_retry_at": next_retry,
        "ai_diagnosis": ai_note,
    }


def compute_adaptive_pacing_multiplier() -> float:
    """Devuelve un multiplicador de pausa (1.0x en operación limpia, hasta 2.0x si hay errores recientes)."""
    hc.init_db()
    since = (dt.datetime.now(hc.LIMA_TZ) - dt.timedelta(minutes=30)).isoformat(timespec="seconds")
    with hc.get_conn() as conn:
        rows = conn.execute(
            "SELECT status, COUNT(*) AS c FROM outbox WHERE updated_at >= ? GROUP BY status",
            (since,),
        ).fetchall()
    counts = {r["status"]: int(r["c"]) for r in rows}
    sent = counts.get("SENT", 0)
    failed = counts.get("FAILED", 0) + counts.get("RETRY_WAIT", 0) + counts.get("MANUAL_REVIEW", 0)
    if failed == 0:
        return 1.0
    total = sent + failed
    ratio = failed / max(1, total)
    # Exigir muestra mínima (>= 3) antes de escalar al máximo 2.0x para evitar falsos positivos
    if ratio >= 0.5 and total >= 3:
        return 2.0
    if ratio >= 0.25 and total >= 2:
        return 1.45
    return 1.15


def resolve_manual_review(action: str = "dismiss", idempotency_key: str = "") -> dict[str, Any]:
    """Resuelve registros en MANUAL_REVIEW ('dismiss' -> CANCELLED_MANUAL, 'retry' -> DRAFTED)."""
    hc.init_db()
    now_iso = hc.now_lima_iso()
    act = (action or "dismiss").strip().lower()
    if act not in ("dismiss", "retry"):
        return {"ok": False, "error": f"Acción inválida: {action}"}

    affected = 0
    with hc.get_conn() as conn:
        if idempotency_key:
            rows = conn.execute(
                "SELECT idempotency_key, channel, target FROM outbox WHERE idempotency_key=? AND status='MANUAL_REVIEW'",
                (idempotency_key,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT idempotency_key, channel, target FROM outbox WHERE status='MANUAL_REVIEW'"
            ).fetchall()

        for r in rows:
            if act == "dismiss":
                conn.execute(
                    "UPDATE outbox SET status='CANCELLED_ALREADY_SENT', error_code='MANUAL_DISMISSED', updated_at=? WHERE idempotency_key=?",
                    (now_iso, r["idempotency_key"]),
                )
                if r["channel"] in ("meta_inbox", "inbox"):
                    conn.execute(
                        "UPDATE leads SET estado_chat='RESPONDIDO', pendiente='NO', requiere_asistencia_especializada='NO', motivo_escalado='' WHERE nombre_key=? AND estado_chat='MANUAL_REVIEW'",
                        (hc.norm_key(r["target"]),),
                    )
                elif r["channel"] in ("meta_comment", "comment"):
                    conn.execute(
                        "UPDATE fb_comments SET status='SKIPPED', processed_at=? WHERE LOWER(autor)=LOWER(?) AND status='MANUAL_REVIEW'",
                        (now_iso, str(r["target"]).strip()),
                    )
            else:
                conn.execute(
                    "UPDATE outbox SET status='DRAFTED', attempts=0, error_code='', last_error='', next_retry_at='', updated_at=? WHERE idempotency_key=?",
                    (now_iso, r["idempotency_key"]),
                )
                if r["channel"] in ("meta_inbox", "inbox"):
                    conn.execute(
                        "UPDATE leads SET estado_chat='PENDIENTE_RESPUESTA', pendiente='SI', requiere_asistencia_especializada='NO', motivo_escalado='' WHERE nombre_key=? AND estado_chat='MANUAL_REVIEW'",
                        (hc.norm_key(r["target"]),),
                    )
                elif r["channel"] in ("meta_comment", "comment"):
                    conn.execute(
                        "UPDATE fb_comments SET status='PENDING' WHERE LOWER(autor)=LOWER(?) AND status='MANUAL_REVIEW'",
                        (str(r["target"]).strip(),),
                    )
            affected += 1
        conn.commit()
    mem_synced = _sync_leads_memoria_from_db()
    hc.record_event("supervisor_v4", f"manual_review_{act}", idempotency_key or "all", "ok", {"affected": affected})
    return {"ok": True, "action": act, "affected": affected, "memoria_json_synced": mem_synced}


def reconcile_stale_outbox(max_attempts: int = MAX_ATTEMPTS) -> dict[str, int]:
    """Reconcilia registros FAILED/PENDING con attempts >= max_attempts hacia MANUAL_REVIEW y sincroniza leads + fb_comments + leads_memoria.json."""
    hc.init_db()
    now_iso = hc.now_lima_iso()
    moved = 0
    with hc.get_conn() as conn:
        rows = conn.execute(
            "SELECT idempotency_key, channel, target, attempts, last_error, payload_json FROM outbox WHERE status IN ('FAILED', 'PENDING') AND attempts >= ?",
            (max_attempts,),
        ).fetchall()
        for r in rows:
            code = classify_dom_error(r["last_error"] or "")
            conn.execute(
                "UPDATE outbox SET status='MANUAL_REVIEW', error_code=?, updated_at=? WHERE idempotency_key=?",
                (code, now_iso, r["idempotency_key"]),
            )
            if r["channel"] in ("meta_inbox", "inbox"):
                conn.execute(
                    "UPDATE leads SET requiere_asistencia_especializada='SI', motivo_escalado=?, pendiente='NO', estado_chat='MANUAL_REVIEW' WHERE nombre_key=? AND estado_chat='PENDIENTE_RESPUESTA'",
                    (f"[{code}] Circuit breaker ({r['attempts']} intentos): {(r['last_error'] or '')[:140]}", hc.norm_key(r["target"])),
                )
            elif r["channel"] in ("meta_comment", "comment"):
                conn.execute(
                    "UPDATE fb_comments SET status='MANUAL_REVIEW', processed_at=? WHERE LOWER(autor)=LOWER(?) AND status IN ('PENDING','DRAFTED')",
                    (now_iso, str(r["target"]).strip()),
                )
            moved += 1
        # Recuperar filas atascadas en SENDING (> 5 minutos sin cerrar por crash/SIGKILL)
        stale_sending_cutoff = (dt.datetime.now(hc.LIMA_TZ) - dt.timedelta(minutes=5)).isoformat(timespec="seconds")
        stale_sending = conn.execute(
            "SELECT idempotency_key, channel, target, attempts FROM outbox WHERE status='SENDING' AND updated_at < ?",
            (stale_sending_cutoff,),
        ).fetchall()
        recovered_sending = 0
        for r in stale_sending:
            att = int(r["attempts"] or 1)
            if att >= max_attempts:
                conn.execute(
                    "UPDATE outbox SET status='MANUAL_REVIEW', error_code='STALE_SENDING_RECOVERY', last_error='[STALE_SENDING_RECOVERY] Proceso interrumpido en SENDING', updated_at=? WHERE idempotency_key=?",
                    (now_iso, r["idempotency_key"]),
                )
            else:
                next_r = (dt.datetime.now(hc.LIMA_TZ) + dt.timedelta(minutes=2)).isoformat(timespec="seconds")
                conn.execute(
                    "UPDATE outbox SET status='RETRY_WAIT', error_code='STALE_SENDING_RECOVERY', last_error='[STALE_SENDING_RECOVERY] Reintento tras interrupción en SENDING', next_retry_at=?, updated_at=? WHERE idempotency_key=?",
                    (next_r, now_iso, r["idempotency_key"]),
                )
            recovered_sending += 1

        # Sincronizar cualquier MANUAL_REVIEW existente en outbox de meta_comment hacia fb_comments
        mr_comm = conn.execute("SELECT target FROM outbox WHERE channel='meta_comment' AND status='MANUAL_REVIEW'").fetchall()
        for r in mr_comm:
            conn.execute(
                "UPDATE fb_comments SET status='MANUAL_REVIEW', processed_at=? WHERE LOWER(autor)=LOWER(?) AND status IN ('PENDING','DRAFTED')",
                (now_iso, str(r["target"]).strip()),
            )
        conn.commit()
    mem_synced = _sync_leads_memoria_from_db()
    return {"moved_to_manual_review": moved, "recovered_stale_sending": recovered_sending, "memoria_json_synced": mem_synced}


if __name__ == "__main__":
    res = reconcile_stale_outbox()
    print(json.dumps({"ok": True, "pacing_multiplier": compute_adaptive_pacing_multiplier(), **res}, ensure_ascii=False))
