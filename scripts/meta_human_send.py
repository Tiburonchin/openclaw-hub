#!/usr/bin/env python3
"""Motor de envío humano multi-mensaje con Verificación Real en el DOM — Meta Business Suite (FB + IG).

Garantías críticas:
1. `BrowserLock` (`flock`) + `Outbox` idempotente + `Rate Limit` (20/hora + cooldown 10 min).
2. Navegación segura dentro de la SPA de Meta (cambia a `Todos los mensajes` o `Instagram` según el canal).
3. Verificación estricta de destinatario: hace clic en el hilo del contacto y CONFIRMA que el panel
   derecho muestra el nombre del contacto antes de escribir (nunca escribe en un chat equivocado).
4. Escritura nativa en el editor Lexical (`focus` + `document.execCommand('insertText')` + `Enter` /
   clic en botón `Enviar`) con pausas humanas reales (`1.0–5.0 s` entre mensajes, `0.26–1.50 s` entre chats).
5. VERIFICACIÓN POST-ENVÍO: comprueba en el DOM del chat que el mensaje enviado realmente apareció
   en pantalla ANTES de marcar `Outbox = SENT` y `RESPONDIDO` en SQLite WAL.
"""

from __future__ import annotations
import os

import argparse
import datetime as dt
import json
import pathlib
import random
import re
import subprocess
import sys
import time

from hub_core import (
    browser_lock,
    check_meta_rate_limit,
    get_conn,
    init_db,
    make_idempotency_key,
    norm_key,
    outbox_begin,
    outbox_mark,
    record_event,
    upsert_leads_batch,
)
from meta_dom_driver import (
    build_inject_message_js,
    build_open_and_verify_inbox_js,
    build_verify_and_send_js,
    ensure_max_viewport,
    eval_js,
    run_browser,
)
from meta_control_supervisor import evaluate_failure_and_regulate
from model_router import is_standalone_url, postprocess_reply_messages

HUB = pathlib.Path(os.environ.get("OPENCLAW_HUB_DIR", str(pathlib.Path(__file__).resolve().parent.parent)))
CONFIG_PATH = HUB / "config" / "meta_business.json"
OPENCLAW_BIN = os.path.join(os.path.expanduser("~"), ".local/bin/openclaw")
LIMA_TZ = dt.timezone(dt.timedelta(hours=-5))


def load_config() -> dict:
    return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))


def is_contact_allowed(cfg: dict, contact_name: str, force: bool = False) -> tuple[bool, str]:
    mode = str(cfg.get("modo", "automatico_horario_laboral")).strip().lower()
    if mode == "pausado" and not force:
        return False, "modo=pausado"
    omit = [o.strip().lower() for o in cfg.get("omitir_contactos", []) if o.strip()]
    cname = contact_name.strip().lower()
    if any(o in cname or cname in o for o in omit) and not force:
        return False, f"Contacto '{contact_name}' está en omitir_contactos"
    return True, f"autorizado (modo={mode})"


def log_activity(cfg: dict, agent: str, action: str, target: str, result: str, model_type: str | None = None,
                 category: str | None = None, live_window: bool | None = None, extra: dict | None = None) -> None:
    """Log each send action independently for training and audit trail.

    Each entry includes: timestamp, agent, action, target, result, model_type,
    category (writing/analysis/answers), live_window status, and any extra fields.
    """
    log_path = pathlib.Path(cfg.get("archivo_bitacora_jsonl", str(HUB / "logs" / "actividad.jsonl")))
    log_path.parent.mkdir(parents=True, exist_ok=True)
    entry = {
        "timestamp": dt.datetime.now(LIMA_TZ).isoformat(timespec="seconds"),
        "agent": agent,
        "action": action,
        "target": target,
        "result": result,
        "model_type": model_type or "unknown",
        "category": category or "unknown",
        "live_window": live_window or False,
    }
    if extra:
        entry.update(extra)
    with log_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, ensure_ascii=False) + "\n")


def update_lead_after_reply(cfg: dict, contact_name: str, sent_messages: list[str]) -> None:
    mem_path = pathlib.Path(cfg.get("archivo_memoria_json", str(HUB / "memorias" / "leads_memoria.json")))
    if not mem_path.exists():
        return
    try:
        mem = json.loads(mem_path.read_text(encoding="utf-8"))
    except Exception:
        return
    ts_iso = dt.datetime.now(LIMA_TZ).isoformat(timespec="seconds")
    joined = " | ".join(sent_messages)
    target = contact_name.strip().lower()
    for lead in mem.get("leads", []):
        lname = str(lead.get("nombre", "")).strip().lower()
        if lname == target or target in lname or lname in target:
            lead["estado_lectura"] = "leido_y_respondido"
            lead["estado_chat"] = "RESPONDIDO"
            lead["pendiente"] = "NO"
            lead["respuesta_enviada"] = f"({len(sent_messages)} msgs verificados, {ts_iso}): {joined[:280]}"
            lead["ultimo_mensaje_notificado"] = lead.get("ultimo_mensaje", "")
            lead["ultima_actualizacion"] = ts_iso
    mem["actualizado"] = ts_iso
    mem_path.write_text(json.dumps(mem, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    upsert_leads_batch(mem.get("leads", []))


def main() -> int:
    parser = argparse.ArgumentParser(description="Envío humano verificado en DOM para Meta Business Suite")
    parser.add_argument("--mode", choices=["inbox", "comment", "react"], default="inbox")
    parser.add_argument("--contact", required=True)
    parser.add_argument("--channel", choices=["Messenger", "Instagram", "auto"], default="auto")
    parser.add_argument("--ref", default="auto")
    parser.add_argument("--thread-ref", default="")
    parser.add_argument("--like-ref", default="")
    parser.add_argument("--react-ref", default="")
    parser.add_argument("--reply-button-ref", default="")
    parser.add_argument("--post-title", default="", help="Título de la publicación en Comentarios FB para seleccionarla antes de actuar")
    parser.add_argument("--messages-json", default="[]")
    parser.add_argument("--agent", default="fb_inbox")
    parser.add_argument("--category", default="answers")
    parser.add_argument("--model-type", default="")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--idempotency-context", default="")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    init_db()
    cfg = load_config()
    allowed, reason = is_contact_allowed(cfg, args.contact, force=args.force)
    if not allowed:
        record_event(args.agent, "envio_bloqueado", args.contact, "omitido", {"motivo": reason})
        print(json.dumps({"ok": False, "blocked": True, "reason": reason}, ensure_ascii=False))
        return 0

    if not args.dry_run and not args.force and args.mode in ("inbox", "comment"):
        rate_ok, rate_msg = check_meta_rate_limit(args.contact, max_per_hour=int(cfg.get("max_respuestas_por_hora", 20)), contact_cooldown_min=10)
        if not rate_ok:
            record_event(args.agent, "rate_limited", args.contact, "blocked", {"motivo": rate_msg})
            print(json.dumps({"ok": False, "rate_limited": True, "reason": rate_msg}, ensure_ascii=False))
            return 0

    profile = cfg.get("perfil_navegador", "meta-business")
    ritmo = cfg.get("ritmo_humano", {})
    msg_min, msg_max = ritmo.get("pausa_entre_mensajes_seg", [1.0, 5.0])
    chat_min, chat_max = ritmo.get("pausa_entre_chats_seg", [0.26, 1.50])

    # Model delegation based on real configured API bank (Groq + NVIDIA + OpenRouter)
    model_type_map = {
        "writing": cfg.get("modelo_escritura", "groq/qwen/qwen3.8-27b"),
        "analysis": cfg.get("modelo_analisis", "nvidia/moonshotai/kimi-k3.1-pro"),
        "answers": cfg.get("modelo_respuestas", "groq/openai/gpt-oss-20b"),
    }

    if args.mode == "react":
        target_ref = args.like_ref or args.react_ref
        if not target_ref:
            print(json.dumps({"ok": False, "error": "Debe indicar --like-ref o --react-ref"}, ensure_ascii=False))
            return 2
        if not args.dry_run:
            with browser_lock(owner=f"meta_react:{args.contact}"):
                run_browser(profile, "click", target_ref)
                time.sleep(random.uniform(0.35, 0.9))
        record_event(args.agent, "reaccion", args.contact, "ok", {"ref": target_ref})
        print(json.dumps({"ok": True, "mode": "react", "contact": args.contact, "dry_run": args.dry_run}, ensure_ascii=False))
        return 0

    messages = json.loads(args.messages_json)
    if not isinstance(messages, list) or len(messages) < 1:
        print("ERROR: --messages-json debe ser una lista JSON con al menos 1 mensaje.", file=sys.stderr)
        return 2
    # En modo inbox: adaptativo sin límite rígido, con enlaces SIEMPRE en burbuja solitaria y cero duplicados
    if args.mode == "inbox":
        messages = postprocess_reply_messages([str(m) for m in messages])
    else:
        messages = [re.sub(r"\s+", " ", str(m or "")).strip() for m in messages if str(m or "").strip()][:1]
    if not messages:
        print("ERROR: --messages-json no contiene mensajes válidos.", file=sys.stderr)
        return 2

    idem_channel = f"meta_{args.mode}"
    idem_context = args.idempotency_context.strip()
    if not idem_context and args.mode == "inbox":
        # Anclar idempotencia al último mensaje entrante del lead en SQLite (no al texto saliente)
        try:
            with get_conn() as conn:
                lrow = conn.execute(
                    "SELECT ultimo_mensaje FROM leads WHERE LOWER(TRIM(nombre))=LOWER(TRIM(?)) LIMIT 1",
                    (args.contact.strip(),),
                ).fetchone()
                if lrow and lrow["ultimo_mensaje"] and not str(lrow["ultimo_mensaje"]).startswith("Tú:"):
                    idem_context = str(lrow["ultimo_mensaje"]).strip()
        except Exception:
            pass
    idem_context = idem_context or "|".join(messages)
    idem_key = make_idempotency_key(idem_channel, args.contact, idem_context)
    if not args.dry_run and not args.force:
        if not outbox_begin(idem_key, idem_channel, args.contact, {"messages": messages, "context": idem_context}):
            print(json.dumps({"ok": True, "skipped_idempotent": True, "contact": args.contact}, ensure_ascii=False))
            return 0
    elif not args.dry_run:
        outbox_begin(idem_key, idem_channel, args.contact, {"messages": messages, "context": idem_context, "forced": True}, cooldown_min=0)

    timings: list[float] = []
    sent_clean: list[str] = []

    resolved_channel = (args.channel or "auto").strip()
    if resolved_channel.lower() == "auto":
        try:
            with get_conn() as conn:
                row = conn.execute(
                    "SELECT canal FROM leads WHERE nombre_key = ?",
                    (norm_key(args.contact),),
                ).fetchone()
                if not row:
                    row = conn.execute(
                        "SELECT canal FROM leads WHERE nombre_key LIKE ? LIMIT 1",
                        (f"%{norm_key(args.contact)}%",),
                    ).fetchone()
                if row and row["canal"]:
                    resolved_channel = str(row["canal"]).strip()
                else:
                    resolved_channel = "Messenger"
        except Exception:
            resolved_channel = "Messenger"
    canal_target = resolved_channel.lower()

    try:
        if not args.dry_run:
            with browser_lock(owner=f"meta_send:{args.mode}:{args.contact}", timeout_sec=75.0):
                # Asegurar viewport máximo configurado (1920x1080) antes de navegar/interactuar
                ensure_max_viewport(profile, cfg)

                if args.mode == "inbox":
                    if canal_target == "instagram":
                        ig_url = cfg.get(
                            "url_instagram",
                            "https://business.facebook.com/latest/inbox/instagram_direct?asset_id=YOUR_META_ASSET_ID",
                        )
                        run_browser(profile, "navigate", ig_url)
                        time.sleep(1.5)
                    else:
                        inbox_url = cfg.get(
                            "url_bandeja",
                            "https://business.facebook.com/latest/inbox/all?asset_id=YOUR_META_ASSET_ID",
                        )
                        try:
                            cur_href = eval_js(profile, "() => window.location.href || ''")
                        except Exception:
                            cur_href = ""
                        if "about:blank" in cur_href or "business.facebook.com/latest/inbox/all" not in cur_href:
                            run_browser(profile, "navigate", inbox_url)
                            time.sleep(1.5)

                    # 1. Asegurar pestaña del canal (Instagram o Todos los mensajes), localizar en 3 niveles y verificar cabecera semántica
                    want_tab = "Instagram" if canal_target == "instagram" else "Todos los mensajes"
                    open_and_verify_js = build_open_and_verify_inbox_js(args.contact, want_tab, max_scroll_steps=10)
                    res_open = eval_js(profile, open_and_verify_js)
                    if "OPEN_VERIFIED" not in res_open:
                        raise RuntimeError(f"No se pudo abrir/verificar el chat de '{args.contact}': {res_open}")

                elif args.mode in ("react", "comment"):
                    # Rama ESTRICTA para Comentarios y Reacciones en Facebook (Meta Business Suite)
                    fb_comm_url = cfg.get(
                        "url_comentarios_fb",
                        "https://business.facebook.com/latest/inbox/facebook?asset_id=YOUR_META_ASSET_ID",
                    )
                    run_browser(profile, "navigate", fb_comm_url)
                    time.sleep(2.2)

                    # GUARDIA CRÍTICA DE AISLAMIENTO: verificar que la URL y pestaña activa sean Comentarios de Facebook
                    href_check = eval_js(profile, "() => window.location.href || ''")
                    if "/inbox/facebook" not in href_check:
                        raise RuntimeError(f"AISLAMIENTO_ABORTADO: se intentó operar comentario fuera de /inbox/facebook (url={href_check})")

                    # Si el comentario pertenece a otra publicación, hacer clic primero en esa publicación en la columna izquierda
                    if args.post_title:
                        ptitle_js = json.dumps(args.post_title.strip()[:40].lower(), ensure_ascii=False)
                        eval_js(
                            profile,
                            f"""async () => {{
                              const sleep = ms => new Promise(r => setTimeout(r, ms));
                              const pt = {ptitle_js};
                              const leftNodes = Array.from(document.querySelectorAll('div, span')).filter(el => {{
                                const r = el.getBoundingClientRect();
                                return r.left < 420 && r.width > 40 && (el.innerText || '').trim().toLowerCase().includes(pt);
                              }});
                              if (leftNodes.length) {{ leftNodes[0].scrollIntoView({{block: 'center'}}); leftNodes[0].click(); await sleep(1500); return 'POST_SELECTED'; }}
                              return 'POST_DEFAULT';
                            }}""",
                        )

                    # Verificar que el autor del comentario esté visible en el panel derecho antes de actuar
                    author_js = json.dumps(args.contact.strip().lower(), ensure_ascii=False)
                    author_visible = eval_js(
                        profile,
                        f"""() => {{
                          const target = {author_js};
                          const ok = Array.from(document.querySelectorAll('a, span, div')).some(el => {{
                            const r = el.getBoundingClientRect();
                            return r.left >= 420 && (el.innerText || '').trim().toLowerCase().includes(target);
                          }});
                          return ok ? 'AUTHOR_VISIBLE' : 'AUTHOR_NOT_VISIBLE';
                        }}""",
                    )
                    if "AUTHOR_VISIBLE" not in author_visible:
                        raise RuntimeError(f"AISLAMIENTO_ABORTADO: el autor '{args.contact}' no está visible en la publicación activa de Comentarios FB.")

                    if args.like_ref:
                        try:
                            run_browser(profile, "click", args.like_ref)
                            time.sleep(0.8)
                        except Exception:
                            eval_js(
                                profile,
                                f"""() => {{
                                  const btns = Array.from(document.querySelectorAll('div[role="button"], span[role="button"], button'))
                                    .filter(el => el.getBoundingClientRect().left >= 420 && /^(me gusta|like)$/i.test((el.innerText || '').trim()));
                                  if (btns.length) {{ btns[0].click(); return 'LIKED'; }}
                                  return 'NO_LIKE_BTN';
                                }}""",
                            )

                    if args.mode == "comment":
                        if args.reply_button_ref:
                            try:
                                run_browser(profile, "click", args.reply_button_ref)
                                time.sleep(0.9)
                            except Exception:
                                eval_js(
                                    profile,
                                    """() => {
                                      const btns = Array.from(document.querySelectorAll('div[role="button"], span[role="button"], button'))
                                        .filter(el => el.getBoundingClientRect().left >= 420 && /^(responder|reply)$/i.test((el.innerText || '').trim()));
                                      if (btns.length) { btns[0].click(); return 'REPLY_OPENED'; }
                                      return 'NO_REPLY_BTN';
                                    }""",
                                )

                # 2. Enviar cada mensaje con AISLAMIENTO ESTRICTO DE CAJA DE TEXTO según modo (inbox vs comment)
                if args.mode != "react":
                    for idx, text in enumerate(messages):
                        clean_text = re.sub(r"\s+", " ", str(text)).strip()
                        if not clean_text:
                            continue
                        inject_js = build_inject_message_js(args.mode, clean_text)
                        inj_res = eval_js(profile, inject_js)
                        if "TYPED" not in inj_res:
                            raise RuntimeError(f"Bloqueo de seguridad de caja de texto ({inj_res}) para '{args.contact}' en modo '{args.mode}'.")
                        run_browser(profile, "press", "Enter")

                        verify_and_click_send_js = build_verify_and_send_js(clean_text)
                        if "BUBBLE_VERIFIED" not in eval_js(profile, verify_and_click_send_js):
                            raise RuntimeError(f"El mensaje #{idx+1} no apareció en las burbujas del chat de '{args.contact}'.")

                        sent_clean.append(clean_text)
                        if idx < len(messages) - 1:
                            if is_standalone_url(clean_text):
                                pause = round(random.uniform(0.65, 1.15), 2)
                            else:
                                pause = round(random.uniform(float(msg_min), float(msg_max)), 2)
                            timings.append(pause)
                            time.sleep(pause)

                chat_switch_pause = round(random.uniform(float(chat_min), float(chat_max)), 2)
                time.sleep(chat_switch_pause)

            outbox_mark(idem_key, "SENT")
            if args.mode == "inbox":
                update_lead_after_reply(cfg, args.contact, sent_clean)
        else:
            for idx, text in enumerate(messages):
                clean_text = re.sub(r"\s+", " ", str(text)).strip()
                if clean_text:
                    sent_clean.append(clean_text)
                if idx < len(messages) - 1:
                    timings.append(round(random.uniform(float(msg_min), float(msg_max)), 2))
            chat_switch_pause = round(random.uniform(float(chat_min), float(chat_max)), 2)
    except Exception as exc:
        if not args.dry_run:
            evaluate_failure_and_regulate(idem_key, idem_channel, args.contact, str(exc))
            record_event(args.agent, f"error_{args.mode}", args.contact, "failed", {"error": str(exc)})
        raise

    category = args.category or "answers"
    model_type = args.model_type or model_type_map.get(category, "groq/openai/gpt-oss-20b")

    log_activity(cfg, args.agent, f"envio_humano_{args.mode}", args.contact, "ok",
                 model_type=model_type, category=category, live_window=cfg.get("live_window_active", False),
                 extra={"mensajes_enviados": len(sent_clean), "pausas_s": timings, "verificado_dom": True})
    record_event(args.agent, f"envio_verificado_{args.mode}", args.contact, "ok", {"sent_count": len(sent_clean), "model": model_type, "category": category, "pausas_s": timings})
    print(json.dumps({"ok": True, "mode": args.mode, "contact": args.contact, "sent_count": len(sent_clean), "dom_verified": True, "msg_pauses_sec": timings, "next_chat_pause_sec": chat_switch_pause, "dry_run": args.dry_run}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
