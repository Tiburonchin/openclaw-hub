#!/usr/bin/env python3
"""Browser Actor Único v4 para Meta Business Suite (Drenaje Priorizado de Outbox sin Cascada CLI).

Responsabilidades:
1. Reclama items de `outbox` (`DRAFTED` o `RETRY_WAIT` vencido) por prioridad (`meta_inbox` > `meta_comment`).
2. Adquiere `browser_lock` una sola vez por lote y fija viewport `1920x1080` una sola vez por sesión.
3. Ejecuta el envío usando `meta_dom_driver` (localización en 3 niveles + verificación semántica ARIA + polling de burbuja).
4. Si ocurre un fallo DOM, delega inmediatamente a `meta_control_supervisor.evaluate_failure_and_regulate()`
   (circuit breaker max 3 intentos + backoff exponencial + diagnóstico IA en errores desconocidos).
5. Aplica pacing adaptativo entre mensajes y chats según la salud reciente del sistema.
"""

from __future__ import annotations
import os

import argparse
import json
import pathlib
import random
import re
import sys
import threading
import time
from typing import Any

SCRIPTS_DIR = pathlib.Path(__file__).resolve().parent.parent / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import agent_bus as bus
import hub_core as hc
import meta_control_supervisor as sup
import meta_dom_driver as dom
import meta_human_send as mhs
import meta_qa_auditor as qa
import model_router as mr

CFG_PATH = pathlib.Path(os.path.join(os.path.expanduser("~"), "Proyectos/openclaw-hub/config/meta_business.json"))


def _send_inbox_item(profile: str, cfg: dict[str, Any], item: dict[str, Any], pacing_mult: float, dry_run: bool = False) -> dict[str, Any]:
    payload = json.loads(item.get("payload_json") or "{}")
    contact = str(payload.get("contact") or item["target"]).strip()
    channel = str(payload.get("channel") or "Messenger").strip().lower()
    raw_messages = [re.sub(r"\s+", " ", str(m)).strip() for m in (payload.get("messages") or []) if str(m).strip()]
    # Envío adaptativo (sin tope rígido): garantiza enlaces siempre en mensaje solitario y cero duplicados
    messages = mr.postprocess_reply_messages(raw_messages)
    if not messages:
        raise RuntimeError(f"Payload sin mensajes para '{contact}'")

    ritmo = cfg.get("ritmo_humano", {})
    msg_min, msg_max = ritmo.get("pausa_entre_mensajes_seg", [0.9, 1.8])
    timings: list[float] = []

    if dry_run:
        return {"ok": True, "contact": contact, "sent_count": len(messages), "dry_run": True}

    if "instagram" in channel:
        ig_url = cfg.get("url_instagram", "https://business.facebook.com/latest/inbox/instagram_direct?asset_id=YOUR_META_ASSET_ID")
        dom.run_browser(profile, "navigate", ig_url)
        time.sleep(1.4)
        want_tab = "Instagram"
    else:
        inbox_url = cfg.get("url_bandeja", "https://business.facebook.com/latest/inbox/all?asset_id=YOUR_META_ASSET_ID")
        try:
            cur_href = dom.eval_js(profile, "() => window.location.href || ''")
        except Exception:
            cur_href = ""
        if "about:blank" in cur_href or "business.facebook.com/latest/inbox/all" not in cur_href:
            dom.run_browser(profile, "navigate", inbox_url)
            time.sleep(1.4)
        want_tab = "Todos los mensajes"

    res_open = dom.eval_js(profile, dom.build_open_and_verify_inbox_js(contact, want_tab, max_scroll_steps=10))
    if "OPEN_VERIFIED" not in res_open:
        raise RuntimeError(f"No se pudo abrir/verificar el chat de '{contact}': {res_open}")

    for idx, clean_text in enumerate(messages):
        inj_res = dom.eval_js(profile, dom.build_inject_message_js("inbox", clean_text))
        if "TYPED" not in inj_res:
            raise RuntimeError(f"Bloqueo de seguridad de caja de texto ({inj_res}) para '{contact}'")
        dom.run_browser(profile, "press", "Enter")

        ver_res = dom.eval_js(profile, dom.build_verify_and_send_js(clean_text))
        if "BUBBLE_VERIFIED" not in ver_res:
            raise RuntimeError(f"BUBBLE_NOT_SEEN: El mensaje #{idx+1} no apareció en las burbujas del chat de '{contact}'")

        if idx < len(messages) - 1:
            if mr.is_standalone_url(clean_text):
                # Breve pausa natural tras enlace solitario para render de preview antes de continuar
                pause = round(random.uniform(0.65, 1.15) * pacing_mult, 2)
            else:
                pause = round(random.uniform(float(msg_min), float(msg_max)) * pacing_mult, 2)
            timings.append(pause)
            time.sleep(pause)

    mhs.update_lead_after_reply(cfg, contact, messages)
    mhs.log_activity(
        cfg,
        payload.get("agent", "fb_inbox"),
        "envio_humano_inbox_v4",
        contact,
        "ok",
        model_type=payload.get("model_used", "groq/qwen/qwen3.8-27b"),
        category=payload.get("category", "answers"),
        extra={"mensajes_enviados": len(messages), "pausas_s": timings, "verificado_dom": True},
    )
    hc.record_event("browser_actor_v4", "envio_verificado_inbox", contact, "ok", {"sent_count": len(messages), "pausas_s": timings})
    hc.append_agent_log("fb_inbox", "envio_humano_inbox_v4", contact, "OK", {"sent_count": len(messages), "pausas_s": timings})
    return {"ok": True, "contact": contact, "sent_count": len(messages), "pausas_s": timings}


def _send_comment_item(profile: str, cfg: dict[str, Any], item: dict[str, Any], pacing_mult: float, dry_run: bool = False) -> dict[str, Any]:
    """Ejecuta reacción ('Me gusta') y respuesta opcional a comentario de publicación de Facebook bajo Browser Actor v4."""
    payload = json.loads(item.get("payload_json") or "{}")
    author = str(payload.get("author") or item["target"]).strip()
    action = str(payload.get("action") or "react").strip().lower()
    post_title = str(payload.get("post_title") or "").strip()
    reply_text = re.sub(r"\s+", " ", str(payload.get("reply_text") or "")).strip()
    comment_hash = str(payload.get("comment_hash") or "").strip()
    model_used = str(payload.get("model_used") or "manual")
    tokens_used = int(payload.get("tokens_used") or 0)

    if dry_run:
        return {"ok": True, "author": author, "action": action, "reply_text": reply_text, "dry_run": True}

    url_comments = cfg.get("url_comentarios_fb", "https://business.facebook.com/latest/inbox/facebook?asset_id=YOUR_META_ASSET_ID")
    url_inbox = cfg.get("url_bandeja", "https://business.facebook.com/latest/inbox/all?asset_id=YOUR_META_ASSET_ID")

    try:
        dom.ensure_and_focus_tab(profile, "/latest/inbox/facebook", url_comments)
        time.sleep(0.5)
        href = dom.eval_js(profile, "() => window.location.href || ''")
        if "/inbox/facebook" not in href:
            raise RuntimeError(f"AISLAMIENTO_ABORTADO: URL inválida para comentarios ({href})")

        if post_title:
            dom.eval_js(profile, dom.build_select_fb_post_js(post_title, max_scroll_steps=8))

        loc_res = dom.eval_js(profile, dom.build_locate_and_react_comment_js(author, open_reply=(action == "reply"), max_scroll_steps=8))
        if "AUTHOR_NOT_VISIBLE" in loc_res:
            raise RuntimeError(f"NOT_FOUND: autor '{author}' no visible en publicación activa")
        if "NO_LIKE" in loc_res and action == "react":
            raise RuntimeError(f"NOT_FOUND: botón Me gusta no encontrado para '{author}'")

        if action == "reply" and reply_text:
            inj_res = dom.eval_js(profile, dom.build_inject_message_js("comment", reply_text))
            if "TYPED" not in inj_res:
                raise RuntimeError(f"NO_SAFE_BOX: bloqueo de caja de comentario ({inj_res}) para '{author}'")
            dom.run_browser(profile, "press", "Enter")
            ver_res = dom.eval_js(profile, dom.build_verify_and_send_js(reply_text))
            if "BUBBLE_VERIFIED" not in ver_res:
                raise RuntimeError(f"BUBBLE_NOT_SEEN: respuesta de comentario no verificada para '{author}'")
    finally:
        try:
            dom.ensure_and_focus_tab(profile, "/latest/inbox/all", url_inbox)
        except Exception:
            pass

    now_iso = hc.now_lima_iso()
    new_status = "REPLIED" if (action == "reply" and reply_text) else "REACTED"
    with hc.get_conn() as conn:
        if comment_hash:
            conn.execute(
                "UPDATE fb_comments SET status=?, draft_reply=?, model_used=?, reaction_sent='Me gusta', processed_at=? WHERE comment_hash=?",
                (new_status, reply_text, model_used, now_iso, comment_hash),
            )
        conn.execute(
            "INSERT INTO fb_comment_actions(comment_hash, autor, action_type, reaction_kind, reply_text, model_used, tokens_used, created_at) VALUES(?,?,?,?,?,?,?,?)",
            (comment_hash or "auto", author, action.upper(), "Me gusta", reply_text, model_used, tokens_used, now_iso),
        )
        conn.commit()
    hc.record_event("browser_actor_v4", f"comment_{action}_verified", author, "ok", {"status": new_status, "model": model_used})
    hc.append_agent_log("fb_comments", f"comment_{action}_v4", author, "OK", {"model": model_used, "tokens": tokens_used})
    return {"ok": True, "author": author, "action": action, "status": new_status, "reply_text": reply_text}


def drain_outbox_batch(max_items: int = 8, dry_run: bool = False) -> dict[str, Any]:
    """Drena hasta `max_items` de outbox bajo un único browser_lock y viewport 1920x1080 cacheado."""
    hc.init_db()
    sup.reconcile_stale_outbox()
    cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
    profile = cfg.get("perfil_navegador", "meta-business")
    pacing_mult = sup.compute_adaptive_pacing_multiplier()
    ritmo = cfg.get("ritmo_humano", {})
    chat_min, chat_max = ritmo.get("pausa_entre_chats_seg", [1.2, 2.5])

    processed: list[dict[str, Any]] = []
    dry_run_keys: list[str] = []
    viewport_ready = False

    try:
      for _ in range(max_items):
        item = hc.outbox_claim_next(("meta_inbox", "meta_comment"))
        if not item:
            break
        idem_key = item["idempotency_key"]
        target = item["target"]
        channel = item["channel"]

        if channel == "meta_inbox":
            allow, reason = mhs.is_contact_allowed(cfg, target, force=False)
            if not allow:
                hc.outbox_mark(idem_key, "CANCELLED_ALREADY_SENT", error=f"Omitido por regla: {reason}", error_code="POLICY_SKIP")
                continue

            # Guardia anti-duplicado por contacto: si ya se envió o hay otro envío activo reciente al mismo contacto, cancelar.
            has_dup, dup_info = hc.outbox_has_recent_or_active_for_target("meta_inbox", target, cooldown_min=10, exclude_key=idem_key)
            if has_dup:
                hc.outbox_mark(
                    idem_key,
                    "CANCELLED_ALREADY_SENT",
                    error=f"Anti-duplicado: ya existe envío {dup_info} para '{target}'",
                    error_code="DUPLICATE_GUARD",
                )
                continue

        rate_ok, rate_reason = hc.check_meta_rate_limit(
            target,
            max_per_hour=int(cfg.get("max_respuestas_por_hora", 28)),
            exclude_key=idem_key,
        )
        if not rate_ok:
            if "Cooldown activo" in rate_reason:
                hc.outbox_mark(idem_key, "CANCELLED_ALREADY_SENT", error=rate_reason, error_code="COOLDOWN_DEDUP")
                bus.emit_bus_event("browser_actor", "rate_limit", target, "cancelled", correlation_key=idem_key, error_code="COOLDOWN_DEDUP", payload={"reason": rate_reason})
                continue
            # Solo devolver a DRAFTED y frenar lote si es límite horario global
            with hc.get_conn() as conn:
                conn.execute("UPDATE outbox SET status='DRAFTED', attempts=MAX(0, attempts-1) WHERE idempotency_key=?", (idem_key,))
                conn.commit()
            bus.emit_bus_event("browser_actor", "rate_limit", target, "paused", correlation_key=idem_key, error_code="HOURLY_LIMIT", payload={"reason": rate_reason})
            break

        # Gate Pre-Envío Editorial y de Políticas (0 tokens) vía Bus de Validaciones
        trace_id = bus.new_trace_id("send")
        t_start = time.monotonic()
        try:
            payload_obj = json.loads(item.get("payload_json") or "{}")
        except Exception:
            payload_obj = {}
        official_wa = str(cfg.get("whatsapp_oficial") or bus.OFFICIAL_PHONE_DEFAULT)
        if channel == "meta_inbox":
            raw_msgs = [str(m) for m in (payload_obj.get("messages") or []) if str(m).strip()]
            val = bus.validate_editorial_and_policy(
                raw_msgs,
                channel="meta_inbox",
                intent=str(payload_obj.get("intent") or ""),
                user_message=str(payload_obj.get("user_message") or ""),
                target=target,
                within_8min=bool(payload_obj.get("within_8min", False)),
                official_phone=official_wa,
                auto_repair=True,
                trace_id=trace_id,
                correlation_key=idem_key,
                agent="browser_actor",
            )
            if val["blocked"]:
                err_summary = "; ".join(f"[{e['rule']}] {e['detail']}" for e in val["errors"])
                hc.outbox_mark(idem_key, "MANUAL_REVIEW", error=f"Editorial Gate: {err_summary}", error_code="EDITORIAL_BLOCK")
                processed.append({"idempotency_key": idem_key, "target": target, "status": "MANUAL_REVIEW", "error_code": "EDITORIAL_BLOCK", "validation": val})
                continue
            if val["repaired"] and val["repaired_messages"]:
                payload_obj["messages"] = mr.postprocess_reply_messages(val["repaired_messages"])
                item["payload_json"] = json.dumps(payload_obj, ensure_ascii=False)
        elif channel == "meta_comment" and str(payload_obj.get("reply_text") or "").strip():
            val = bus.validate_editorial_and_policy(
                [str(payload_obj["reply_text"])],
                channel="meta_comment",
                intent=str(payload_obj.get("intent_type") or ""),
                target=target,
                official_phone=official_wa,
                auto_repair=True,
                trace_id=trace_id,
                correlation_key=idem_key,
                agent="browser_actor",
            )
            if val["blocked"]:
                err_summary = "; ".join(f"[{e['rule']}] {e['detail']}" for e in val["errors"])
                hc.outbox_mark(idem_key, "MANUAL_REVIEW", error=f"Editorial Gate: {err_summary}", error_code="EDITORIAL_BLOCK")
                processed.append({"idempotency_key": idem_key, "target": target, "status": "MANUAL_REVIEW", "error_code": "EDITORIAL_BLOCK", "validation": val})
                continue
            if val["repaired"] and val["repaired_messages"]:
                payload_obj["reply_text"] = val["repaired_messages"][0]
                item["payload_json"] = json.dumps(payload_obj, ensure_ascii=False)

        try:
            if not dry_run:
                with hc.browser_lock(owner=f"actor_v4:{channel}:{target}", timeout_sec=75.0):
                    if not viewport_ready:
                        dom.ensure_max_viewport(profile, cfg)
                        viewport_ready = True
                    if channel == "meta_comment":
                        res = _send_comment_item(profile, cfg, item, pacing_mult, dry_run=False)
                    else:
                        res = _send_inbox_item(profile, cfg, item, pacing_mult, dry_run=False)
            else:
                if channel == "meta_comment":
                    res = _send_comment_item(profile, cfg, item, pacing_mult, dry_run=True)
                else:
                    res = _send_inbox_item(profile, cfg, item, pacing_mult, dry_run=True)

            elapsed_ms = (time.monotonic() - t_start) * 1000.0
            if not dry_run:
                hc.outbox_mark(idem_key, "SENT")
            else:
                dry_run_keys.append(idem_key)
            bus.emit_bus_event(
                "browser_actor",
                "post_validate",
                target,
                "ok",
                trace_id=trace_id,
                correlation_key=idem_key,
                latency_ms=elapsed_ms,
                payload={"channel": channel, "dry_run": dry_run, "sent_count": res.get("sent_count", 1)},
            )
            # Disparar QA Auditor asíncrono post-envío (no bloquea el drenaje)
            if not dry_run and channel == "meta_inbox":
                sent_joined = " | ".join(res.get("messages") or payload_obj.get("messages") or [])
                u_msg = str(payload_obj.get("user_message") or "")
                threading.Thread(
                    target=qa.audit_and_queue,
                    args=(target, u_msg, sent_joined),
                    kwargs={"use_llm": True, "trace_id": trace_id},
                    daemon=True,
                ).start()
            processed.append({"idempotency_key": idem_key, "target": target, "status": "SENT", "trace_id": trace_id, **res})
            if not dry_run:
                time.sleep(round(random.uniform(float(chat_min), float(chat_max)) * pacing_mult, 2))
        except Exception as exc:
            elapsed_ms = (time.monotonic() - t_start) * 1000.0
            reg = sup.evaluate_failure_and_regulate(idem_key, channel, target, str(exc))
            bus.emit_bus_event(
                "browser_actor",
                "send",
                target,
                "failed",
                trace_id=trace_id,
                correlation_key=idem_key,
                latency_ms=elapsed_ms,
                error_code=str(reg.get("error_code") or "SEND_ERROR"),
                payload={"new_status": reg.get("new_status"), "error": str(exc)[:220]},
            )
            processed.append({"idempotency_key": idem_key, "target": target, "status": reg["new_status"], "error_code": reg["error_code"], "trace_id": trace_id})
    finally:
        if dry_run and dry_run_keys:
            with hc.get_conn() as conn:
                for dk in dry_run_keys:
                    conn.execute(
                        "UPDATE outbox SET status='DRAFTED', attempts=MAX(0, attempts-1) WHERE idempotency_key=? AND status='SENDING'",
                        (dk,),
                    )
                conn.commit()

    return {
        "ok": True,
        "pacing_multiplier": pacing_mult,
        "processed_count": len(processed),
        "processed": processed,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Browser Actor Único v4 para drenaje priorizado de Outbox")
    parser.add_argument("--max-items", type=int, default=8)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    out = drain_outbox_batch(max_items=args.max_items, dry_run=args.dry_run)
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
