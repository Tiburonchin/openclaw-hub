#!/usr/bin/env python3
"""Vigía Automático por Horario Laboral + Worker FIFO (0 tokens LLM) — Meta Business Suite (FB + IG).

Comportamiento exacto:
1. Cada 5 segundos procesa cualquier trabajo encolado manualmente en `browser_queue` (FIFO SQLite WAL).
2. Cada 60 segundos escanea `Todos los mensajes` + `No leídos` (y cada 3er ciclo incluye `Instagram Direct`
   y `Comentarios de Facebook`) bajo `BrowserLock` (`flock`).
3. Regla de Horario Laboral (`08:00–13:00` y `15:00–17:00 America/Lima`):
   - EN HORARIO LABORAL (y `modo` en `automatico_horario_laboral` o `pasada_automatizada`):
     Responde AUTOMÁTICAMENTE a cada contacto `NUEVO` o `VOLVIO_A_ESCRIBIR` válido (excluyendo spam,
     omitidos y casos de asistencia humana), variando aleatoriamente entre los 3 estilos fluidos
     (2-4 mensajes cortos con pausas 1-5s y 0.26-1.50s) y envía un REPORTE EJECUTIVO a Telegram al finalizar!
   - FUERA DE HORARIO LABORAL (o en modo `supervision_interactiva`):
     NO responde automáticamente; solo guarda el lead y envía una alerta resumida a Telegram
     esperando tu orden manual.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import pathlib
import subprocess
import sys
import time
import urllib.parse
import urllib.request

from hub_core import browser_lock, claim_next_job, finish_job, get_conn, init_db, record_event
import agent_bus as bus

HUB = pathlib.Path(os.environ.get("OPENCLAW_HUB_DIR", str(pathlib.Path(__file__).resolve().parent.parent)))
CFG_PATH = HUB / "config" / "meta_business.json"
ENV_PATH = pathlib.Path(os.environ.get("OPENCLAW_ENV_PATH", str(pathlib.Path.home() / ".config/openclaw/.env")))
OPENCLAW_BIN = os.path.join(os.path.expanduser("~"), ".local/bin/openclaw")
SCAN_SCRIPT = str(HUB / "scripts" / "meta_inbox_scan.py")
COMMENTS_SCAN_SCRIPT = str(HUB / "scripts" / "meta_comments_scan.py")
COMMENTS_WORKER_SCRIPT = str(HUB / "scripts" / "meta_comment_worker.py")
SMART_SCRIPT = str(HUB / "scripts" / "meta_smart_responder.py")
SEND_SCRIPT = str(HUB / "scripts" / "meta_human_send.py")
SCAN_INTERVAL_SEC = 60
IG_SCAN_INTERVAL_SEC = 180
COMMENTS_SCAN_INTERVAL_SEC = 120
POLL_QUEUE_SEC = 3
LIMA_TZ = dt.timezone(dt.timedelta(hours=-5))


def load_config() -> dict:
    """Carga la configuración vigente de Meta Business Suite desde config/meta_business.json."""
    try:
        return json.loads(CFG_PATH.read_text(encoding="utf-8"))
    except Exception:
        return {"modo": "automatico_horario_laboral", "arquitectura_v4": True, "perfil_navegador": "meta-business"}


def load_env_token(key: str) -> str:
    if os.environ.get(key):
        return os.environ[key]
    if ENV_PATH.exists():
        for line in ENV_PATH.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            if k.strip() == key:
                return v.strip().strip('"').strip("'")
    if key == "TELEGRAM_BOT_TOKEN":
        try:
            oc_path = pathlib.Path.home() / ".openclaw" / "openclaw.json"
            if oc_path.exists():
                oc = json.loads(oc_path.read_text(encoding="utf-8"))
                tok = oc.get("channels", {}).get("telegram", {}).get("botToken", "")
                if isinstance(tok, str) and tok.strip():
                    return tok.strip()
        except Exception:
            pass
    return ""


def send_telegram_report(chat_id: str, text: str) -> None:
    token = load_env_token("TELEGRAM_BOT_TOKEN")
    if not token or not chat_id:
        record_event("telegram", "report_skipped", str(chat_id), "no_token", {})
        return
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    for parse_mode in ("Markdown", None):
        params = {"chat_id": chat_id, "text": text}
        if parse_mode:
            params["parse_mode"] = parse_mode
        payload = urllib.parse.urlencode(params).encode("utf-8")
        try:
            urllib.request.urlopen(urllib.request.Request(url, data=payload, method="POST"), timeout=15)
            return
        except Exception as exc:
            if parse_mode is None:
                record_event("telegram", "report_error", str(chat_id), "failed", {"error": str(exc)[:200]})


def in_work_hours(cfg: dict) -> tuple[bool, str]:
    hhmm = dt.datetime.now(LIMA_TZ).strftime("%H:%M")
    for w in cfg.get("horarios_atencion_fluida", []):
        if w.get("inicio", "08:00") <= hhmm <= w.get("fin", "13:00"):
            return True, f"{w.get('turno', 'laboral')} ({w.get('inicio')}-{w.get('fin')})"
    return False, f"fuera de horario laboral ({hhmm})"


def run_auto_pass_on_pending(cfg: dict, scan_data: dict) -> list[dict]:
    """Responde automáticamente a todos los pendientes válidos en horario laboral y devuelve el resumen."""
    pendientes = scan_data.get("pendientes_para_responder", [])
    omit = [o.strip().lower() for o in cfg.get("omitir_contactos", []) if o.strip()]
    replied_summary: list[dict] = []

    if cfg.get("arquitectura_v4", True):
        import concurrent.futures
        import meta_browser_actor as mba
        import meta_smart_responder as msr

        valid_leads = []
        for lead in pendientes:
            name = lead.get("nombre", "")
            if not name or name == "[new]":
                continue
            if any(o in name.lower() or name.lower() in o for o in omit):
                continue
            if str(lead.get("requiere_asistencia_especializada", "NO")).upper() == "SI":
                continue
            valid_leads.append(lead)

        if valid_leads:
            catalog = msr.load_catalog()
            draft_map: dict[str, dict] = {}
            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
                futs = {pool.submit(msr.draft_lead_to_outbox, ld, catalog): ld for ld in valid_leads}
                for fut, ld in futs.items():
                    try:
                        dres = fut.result()
                        draft_map[ld["nombre"]] = {"lead": ld, "draft": dres}
                    except Exception:
                        pass

            actor_out = mba.drain_outbox_batch(max_items=len(valid_leads) + 2, dry_run=False)
            for item in actor_out.get("processed", []):
                if item.get("status") == "SENT":
                    cname = item["target"]
                    info = draft_map.get(cname, {})
                    ld = info.get("lead", {})
                    dr = info.get("draft", {})
                    replied_summary.append(
                        {
                            "nombre": cname,
                            "canal": ld.get("canal", "Messenger"),
                            "tipo": ld.get("tipo_contacto", "NUEVO"),
                            "programa": ld.get("programa_interes", ""),
                            "estilo": "v4_formal",
                            "msgs": item.get("sent_count", len(dr.get("messages", []))),
                        }
                    )
    else:
        for lead in pendientes:
            name = lead.get("nombre", "")
            if not name or name == "[new]":
                continue
            if any(o in name.lower() or name.lower() in o for o in omit):
                continue
            if str(lead.get("requiere_asistencia_especializada", "NO")).upper() == "SI":
                continue

            # meta_human_send.py navega atómicamente según el canal dentro de browser_lock
            canal = lead.get("canal", "Messenger")

            res = subprocess.run(
                [sys.executable, SMART_SCRIPT, "--contact", name, "--style", "random", "--send"],
                capture_output=True, text=True, timeout=150,
            )
            if res.returncode == 0 and res.stdout.strip().startswith("{"):
                data = json.loads(res.stdout)
                env_res = data.get("envio_resultado", {})
                if env_res.get("ok") and not env_res.get("skipped_idempotent") and not env_res.get("rate_limited"):
                    replied_summary.append(
                        {
                            "nombre": name,
                            "canal": canal,
                            "tipo": lead.get("tipo_contacto", "NUEVO"),
                            "programa": data.get("deteccion", {}).get("programa_detectado", lead.get("programa_interes", "")),
                            "estilo": data.get("estilo_seleccionado", "aleatorio"),
                            "msgs": env_res.get("sent_count", 0),
                        }
                    )

    if replied_summary:
        lines = [
            "✅ *REPORTE AUTOMÁTICO — POSGRADO UNAC (HORARIO LABORAL)*",
            f"🕒 `{dt.datetime.now(LIMA_TZ).strftime('%Y-%m-%d %H:%M')} America/Lima`",
            f"📨 *Chats respondidos en esta pasada:* `{len(replied_summary)}`",
            "",
        ]
        for r in replied_summary:
            badge = "🆕 NUEVO" if r["tipo"] == "NUEVO" else "🔄 VOLVIÓ"
            lines.append(
                f"• *{r['nombre']}* ({r['canal']} — {badge})\n"
                f"  🎯 {r['programa'][:90]}\n"
                f"  💬 {r['msgs']} msgs fluidos (`{r['estilo']}`) + derivación web"
            )
        lines.append("\n📊 _Supervisa todo en vivo en tu Panel: http://127.0.0.1:18795/_")
        send_telegram_report(str(cfg.get("reporte_telegram_id", "YOUR_TELEGRAM_CHAT_ID")), "\n".join(lines))
        record_event("auto_worker", "auto_pass_completed", f"{len(replied_summary)} chats", "ok", {"replied": [r["nombre"] for r in replied_summary]})

    return replied_summary


def append_agent_log(agent: str, action: str, target: str, result: str, meta: dict | None = None) -> None:
    try:
        adir = HUB / "memorias" / "agents" / agent
        adir.mkdir(parents=True, exist_ok=True)
        entry = {
            "timestamp": dt.datetime.now(LIMA_TZ).isoformat(timespec="seconds"),
            "agent": agent,
            "action": action,
            "target": target,
            "result": result,
            "meta": meta or {},
        }
        with (adir / "action_log.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except Exception:
        pass


def process_queued_job(job: dict) -> None:
    job_id = job["id"]
    jtype = job["job_type"]
    payload = json.loads(job.get("payload_json") or "{}")
    try:
        if jtype == "reply_inbox":
            record_event("fb_inbox", "cycle_reply_start", payload["contact"], "running", {"job_id": job_id, "phase": "envio"})
            cmd = [
                sys.executable,
                SEND_SCRIPT,
                "--mode",
                "inbox",
                "--contact",
                payload["contact"],
                "--channel",
                str(payload.get("channel") or "auto"),
                "--ref",
                "auto",
                "--agent",
                "fb_inbox",
                "--idempotency-context",
                payload.get("context", payload["contact"]),
                "--messages-json",
                json.dumps(payload["messages"], ensure_ascii=False),
            ]
            if payload.get("ref_actual") and payload["ref_actual"] not in ("auto", "-"):
                cmd.extend(["--thread-ref", payload["ref_actual"]])
            if payload.get("force"):
                cmd.append("--force")
            res = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
            ok = res.returncode == 0
            finish_job(job_id, "DONE" if ok else "FAILED", {"rc": res.returncode, "out": res.stdout.strip()[-500:]})
            record_event("fb_inbox", "cycle_reply_done", payload["contact"], "ok" if ok else "failed", {"job_id": job_id})
            append_agent_log("fb_inbox", "reply_inbox", payload["contact"], "OK" if ok else "FAILED", {"job_id": job_id})
        elif jtype == "meta_reply":
            contact = payload.get("contact") or job.get("target", "")
            record_event("fb_inbox", "cycle_reply_start", contact, "running", {"job_id": job_id, "phase": "respuesta"})
            cfg = load_config()
            if cfg.get("arquitectura_v4", True):
                import hub_core as hc
                import meta_browser_actor as mba
                import meta_smart_responder as msr

                with hc.get_conn() as conn:
                    lrow = conn.execute("SELECT * FROM leads WHERE LOWER(nombre)=LOWER(?) LIMIT 1", (contact.strip(),)).fetchone()
                lead_obj = dict(lrow) if lrow else {"nombre": contact, "canal": "Messenger", "ultimo_mensaje": ""}
                dres = msr.draft_lead_to_outbox(lead_obj)
                ares = mba.drain_outbox_batch(max_items=2, dry_run=False)
                ok = bool(dres.get("ok"))
                finish_job(job_id, "DONE" if ok else "FAILED", {"draft": dres, "actor": ares})
            else:
                res = subprocess.run(
                    [sys.executable, SMART_SCRIPT, "--contact", contact, "--style", "2", "--send"],
                    capture_output=True, text=True, timeout=150,
                )
                ok = res.returncode == 0
                finish_job(job_id, "DONE" if ok else "FAILED", {"rc": res.returncode, "out": res.stdout.strip()[-500:]})
            record_event("fb_inbox", "cycle_reply_done", contact, "ok" if ok else "failed", {"job_id": job_id})
            append_agent_log("fb_inbox", "meta_reply", contact, "OK" if ok else "FAILED", {"job_id": job_id})
        elif jtype == "meta_scan_orchestrate":
            record_event("secretario", "cycle_orchestrate_start", "inbox", "running", {"job_id": job_id, "phase": "escaneo"})
            res = subprocess.run([sys.executable, SCAN_SCRIPT, "--skip-comments"], capture_output=True, text=True, timeout=120)
            ok = res.returncode == 0
            cfg = load_config()
            if ok and cfg.get("arquitectura_v4", True):
                subprocess.run([sys.executable, str(HUB / "scripts" / "meta_orchestrator.py"), "--enqueue-pending"], capture_output=True, text=True, timeout=60)
            finish_job(job_id, "DONE" if ok else "FAILED", {"rc": res.returncode, "out": res.stdout.strip()[-500:]})
            record_event("secretario", "cycle_orchestrate_done", "inbox", "ok" if ok else "failed", {"job_id": job_id})
            append_agent_log("secretario", "meta_scan_orchestrate", "inbox", "OK" if ok else "FAILED", {"job_id": job_id})
        else:
            finish_job(job_id, "SKIPPED", {"reason": f"unknown job_type={jtype}"})
    except Exception as exc:
        finish_job(job_id, "FAILED", {"error": str(exc)})
        record_event("watcher_worker", "job_failed", str(job_id), "failed", {"error": str(exc)})
        append_agent_log("secretario", jtype, str(job_id), "FAILED", {"error": str(exc)})


def _cdp_check_inbox_delta(last_title_sig: str) -> tuple[bool, str]:
    """Detector Event-Driven 0-tokens vía Chromium CDP HTTP (127.0.0.1:18801/json/list).
    Soporta doble pestaña persistente (Inbox `/latest/inbox/all` + Comentarios `/latest/inbox/facebook`)
    sin recargar ninguna pestaña (<2 ms, 0 tokens).
    """
    try:
        req = urllib.request.Request("http://127.0.0.1:18801/json/list", method="GET")
        with urllib.request.urlopen(req, timeout=1.5) as resp:
            targets = json.loads(resp.read().decode("utf-8"))
        sigs = []
        any_unread = False
        for t in targets:
            if t.get("type") != "page":
                continue
            url = str(t.get("url") or "")
            if "business.facebook.com" in url:
                title = str(t.get("title") or "").strip()
                base_u = url.split("?")[0]
                sigs.append(f"{title}|{base_u}")
                if title.startswith("(") and ")" in title[:6]:
                    any_unread = True
        if sigs:
            sig = " || ".join(sorted(sigs))
            changed = bool(last_title_sig and sig != last_title_sig)
            if any_unread and (changed or not last_title_sig):
                return True, sig
            return changed and any_unread, sig
    except Exception:
        pass
    return False, last_title_sig


def _check_dom_mutation_alert(profile: str) -> bool:
    """Verifica el MutationObserver inyectado en Meta bajo browser_lock corto (no bloqueante, <5 ms)."""
    try:
        import meta_dom_driver as dom

        with browser_lock(owner="watcher_dom_mut", timeout_sec=1.5):
            raw = dom.eval_js(profile, dom.build_check_mutation_dirty_js(), timeout=5)
            if '"installed":false' in raw or '"installed": false' in raw:
                dom.eval_js(profile, dom.build_install_mutation_observer_js(), timeout=5)
                return False
            return '"dirty":true' in raw or '"dirty": true' in raw
    except Exception:
        return False


def main() -> int:
    init_db()
    last_scan = 0.0
    last_ig_scan = 0.0
    last_comments_scan = 0.0
    last_mut_check = 0.0
    scan_cycle = 0
    last_cdp_sig = ""
    cdp_poll_sec = 2.0
    tab_parked = False

    while True:
        job = claim_next_job()
        if job:
            tab_parked = False
            process_queued_job(job)
            continue

        cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
        mode = str(cfg.get("modo", "automatico_horario_laboral")).lower()
        is_work, _ = in_work_hours(cfg)
        auto_reply_active = (mode == "pasada_automatizada") or (mode == "automatico_horario_laboral" and is_work)

        # En modo pausado no ejecutar escaneos periódicos (evita tormenta de CPU/Node CLI); solo atender browser_queue
        if mode == "pausado":
            if not tab_parked:
                try:
                    profile = cfg.get("perfil_navegador", "meta-business")
                    with browser_lock(owner="watcher_tab_park", timeout_sec=15.0):
                        subprocess.run(
                            [OPENCLAW_BIN, "browser", "--browser-profile", profile, "navigate", "about:blank"],
                            capture_output=True, text=True, timeout=15
                        )
                    tab_parked = True
                    last_cdp_sig = ""
                except Exception:
                    pass
            time.sleep(POLL_QUEUE_SEC)
            continue

        tab_parked = False

        # Event-Driven CDP (<3s) + MutationObserver cada 3s sin recargas durante horario laboral / modo 24/7
        cdp_triggered = False
        now = time.monotonic()
        if auto_reply_active:
            cdp_triggered, last_cdp_sig = _cdp_check_inbox_delta(last_cdp_sig)
            if not cdp_triggered and (now - last_mut_check >= 3.0):
                last_mut_check = now
                if _check_dom_mutation_alert(cfg.get("perfil_navegador", "meta-business")):
                    cdp_triggered = True
                    record_event("auto_worker", "dom_mutation_trigger", "meta-business", "running", {"source": "mutation_observer"})
            elif cdp_triggered:
                record_event("auto_worker", "cdp_instant_trigger", "meta-business", "running", {"sig": last_cdp_sig[:120]})

        if cdp_triggered or (now - last_scan >= SCAN_INTERVAL_SEC):
            # Esperar si OpenClaw Gateway (:18789) aún está iniciando (evita falsos scan_cycle_error tras reinicio)
            gw_up = False
            try:
                import socket as _sock
                with _sock.create_connection(("127.0.0.1", 18789), timeout=0.6):
                    gw_up = True
            except OSError:
                gw_up = False
            if not gw_up:
                time.sleep(2.0)
                continue

            scan_cycle += 1
            # Siempre pasar --skip-comments: Pipeline B (meta_comments_scan.py) escanea comentarios por separado,
            # evitando doble navegación y timeouts de 120s en meta_inbox_scan.py.
            cmd = [sys.executable, SCAN_SCRIPT, "--skip-comments"]
            if not auto_reply_active:
                cmd.append("--notify-telegram")
            if (not cdp_triggered) and (now - last_ig_scan >= IG_SCAN_INTERVAL_SEC):
                cmd.append("--include-instagram")
                last_ig_scan = now

            try:
                t_scan = time.monotonic()
                res = subprocess.run(cmd, capture_output=True, text=True, timeout=140)
                if res.returncode == 0 and res.stdout.strip().startswith("{"):
                    scan_data = json.loads(res.stdout)
                    record_event(
                        "auto_worker",
                        "scan_cycle_ok",
                        "meta-business",
                        "ok",
                        {"pendientes": scan_data.get("pendientes_totales", 0), "dur_s": round(time.monotonic() - t_scan, 1)},
                    )
                    if auto_reply_active and scan_data.get("ok") and scan_data.get("pendientes_totales", 0) > 0:
                        run_auto_pass_on_pending(cfg, scan_data)
                else:
                    record_event(
                        "auto_worker",
                        "scan_cycle_error",
                        "meta-business",
                        "error",
                        {"rc": res.returncode, "error": (res.stderr or res.stdout)[-200:]},
                    )
            except Exception as exc:
                record_event("auto_worker", "scan_cycle_error", "meta-business", "error", {"error": str(exc)[:200]})

            # Flujo continuo y paralelo v4:
            # 1) Si Pipeline B (Comentarios) está vencido y no hay disparo CDP urgente ni jobs P1,
            #    ejecutamos el drafting/escaneo de Pipeline B y el drenaje continuo del Outbox en armonía.
            has_p1_jobs = False
            try:
                with get_conn() as conn:
                    has_p1_jobs = conn.execute("SELECT COUNT(*) AS c FROM browser_queue WHERE status IN ('PENDING','RUNNING')").fetchone()["c"] > 0
            except Exception:
                pass

            if (not cdp_triggered) and (not has_p1_jobs) and (now - last_comments_scan >= COMMENTS_SCAN_INTERVAL_SEC):
                try:
                    t_c = time.monotonic()
                    subprocess.run([sys.executable, COMMENTS_SCAN_SCRIPT], capture_output=True, text=True, timeout=110)
                    if auto_reply_active:
                        wres = subprocess.run([sys.executable, COMMENTS_WORKER_SCRIPT, "--drip-step"], capture_output=True, text=True, timeout=75)
                        c_ms = (time.monotonic() - t_c) * 1000.0
                        if wres.returncode != 0:
                            bus.emit_bus_event("fb_comments", "drip_step", "facebook", "failed", latency_ms=c_ms, error_code="DRIP_ERROR", payload={"rc": wres.returncode, "err": (wres.stderr or wres.stdout)[-200:]})
                        else:
                            bus.emit_bus_event("fb_comments", "drip_step", "facebook", "ok", latency_ms=c_ms, payload={"out": wres.stdout.strip()[-200:]})
                    _, last_cdp_sig = _cdp_check_inbox_delta("")
                except Exception as exc:
                    bus.emit_bus_event("fb_comments", "comments_cycle", "facebook", "error", error_code="COMMENTS_EXCEPTION", payload={"error": str(exc)[:200]})
                last_comments_scan = time.monotonic()

            # Drenaje continuo de cualquier item DRAFTED o RETRY_WAIT listo en outbox (Pipeline A + B unificados)
            if auto_reply_active and cfg.get("arquitectura_v4", True):
                try:
                    import meta_browser_actor as mba
                    with get_conn() as conn:
                        ready_outbox = conn.execute(
                            "SELECT COUNT(*) AS c FROM outbox WHERE channel IN ('meta_inbox','meta_comment') AND status IN ('DRAFTED','RETRY_WAIT')"
                        ).fetchone()["c"]
                    if ready_outbox > 0:
                        t_d = time.monotonic()
                        d_out = mba.drain_outbox_batch(max_items=6, dry_run=False)
                        bus.emit_bus_event(
                            "auto_worker",
                            "continuous_drain",
                            "outbox",
                            "ok",
                            latency_ms=(time.monotonic() - t_d) * 1000.0,
                            payload={"processed": d_out.get("processed_count", 0), "pacing": d_out.get("pacing_multiplier", 1.0)},
                            mirror_legacy_events=False,
                        )
                except Exception as exc:
                    bus.emit_bus_event("auto_worker", "continuous_drain", "outbox", "error", error_code="DRAIN_ERROR", payload={"error": str(exc)[:200]})

            # Tab Parking inteligente (corregido: usa perfil_navegador + browser_lock + OPENCLAW_BIN)
            if not auto_reply_active:
                try:
                    profile = cfg.get("perfil_navegador", "meta-business")
                    with browser_lock(owner="watcher_tab_park", timeout_sec=15.0):
                        subprocess.run(
                            [OPENCLAW_BIN, "browser", "--browser-profile", profile, "navigate", "about:blank"],
                            capture_output=True, text=True, timeout=15
                        )
                    last_cdp_sig = ""
                except Exception:
                    pass
            last_scan = time.monotonic()

        time.sleep(cdp_poll_sec if auto_reply_active else POLL_QUEUE_SEC)


if __name__ == "__main__":
    sys.exit(main())
