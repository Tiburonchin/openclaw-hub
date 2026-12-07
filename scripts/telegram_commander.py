#!/usr/bin/env python3
"""Comando Central y Menú Interactivo de Telegram para OpenClaw Hub (Posgrado UNAC).

Diseñado para convivir sin conflictos con openclaw-gateway (NO hace getUpdates):
- --register-commands : Registra los comandos en el botón Menú oficial de Telegram (setMyCommands).
- --send-menu         : Envía el menú accesible con botones rápidos (ReplyKeyboardMarkup) al chat autorizado.
- --intent "<texto>"  : Interpreta lenguaje natural o pulsaciones de botones y ejecuta la acción real.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import urllib.parse
import urllib.request

HUB = pathlib.Path(os.environ.get("OPENCLAW_HUB_DIR", str(pathlib.Path(__file__).resolve().parent.parent)))
SCRIPTS = HUB / "scripts"
sys.path.insert(0, str(SCRIPTS))
import hub_core as hc  # noqa: E402

CFG_PATH = HUB / "config" / "meta_business.json"
OPENCLAW_JSON = pathlib.Path(os.environ.get("OPENCLAW_HOME", str(pathlib.Path.home() / ".openclaw"))) / "openclaw.json"
ENV_PATH = pathlib.Path(os.environ.get("OPENCLAW_ENV_PATH", str(pathlib.Path.home() / ".config/openclaw/.env")))
LIMA_TZ = dt.timezone(dt.timedelta(hours=-5))

BOT_COMMANDS = [
    {"command": "menu", "description": "Mostrar menú con botones rápidos"},
    {"command": "reporte", "description": "Reporte instantáneo de leads, outbox y modelos"},
    {"command": "escanear", "description": "Escanear Messenger e Instagram ahora"},
    {"command": "responder", "description": "Responder pendientes o a un contacto"},
    {"command": "modo", "description": "Ver o cambiar modo (24/7, horario, manual, pausado)"},
    {"command": "vigia", "description": "Estado, iniciar o detener el Vigía Automático"},
    {"command": "modelos", "description": "Ver banco de modelos activos (Groq, NVIDIA, OpenRouter)"},
    {"command": "errores", "description": "Ver últimos logs de errores y QA"},
    {"command": "pc", "description": "Estado de la PC (RAM, disco y servicios)"},
]

MENU_KEYBOARD = {
    "keyboard": [
        [{"text": "📊 Reporte Posgrado"}, {"text": "🔍 Escanear Inbox"}],
        [{"text": "✉️ Responder Pendientes"}, {"text": "⚡ Modo 24/7"}],
        [{"text": "🕒 Modo Horario Laboral"}, {"text": "⏸️ Pausar Bot"}],
        [{"text": "🤖 Modelos & Agentes"}, {"text": "⚠️ Logs & QA"}],
        [{"text": "🟢 Iniciar Vigía"}, {"text": "🔴 Detener Vigía"}],
        [{"text": "💻 Estado PC"}, {"text": "📋 Mostrar Menú"}],
    ],
    "resize_keyboard": True,
    "is_persistent": True,
    "input_field_placeholder": "Escribe cualquier orden o toca un botón...",
}


def load_telegram_creds() -> tuple[str, str]:
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "")
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "")
    if not token and ENV_PATH.exists():
        for line in ENV_PATH.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line.startswith("TELEGRAM_BOT_TOKEN="):
                token = line.split("=", 1)[1].strip().strip('"').strip("'")
                break
    try:
        oc = json.loads(OPENCLAW_JSON.read_text(encoding="utf-8"))
        tg = oc.get("channels", {}).get("telegram", {})
        if tg.get("defaultTo"):
            chat_id = str(tg["defaultTo"])
        if not token and isinstance(tg.get("botToken"), str):
            token = tg["botToken"]
    except Exception:
        pass
    return token, chat_id


def tg_api(method: str, payload: dict) -> dict:
    token, _ = load_telegram_creds()
    if not token:
        return {"ok": False, "error": "TELEGRAM_BOT_TOKEN no encontrado"}
    url = f"https://api.telegram.org/bot{token}/{method}"
    req = urllib.request.Request(
        url,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.loads(resp.read().decode("utf-8"))


def register_commands() -> dict:
    return tg_api("setMyCommands", {"commands": BOT_COMMANDS})


def send_menu(text: str | None = None) -> dict:
    _, chat_id = load_telegram_creds()
    msg = text or (
        "🎛️ *OpenClaw Mission Control — Menú Rápido*\n"
        "Toca cualquier botón abajo o escríbeme libremente lo que necesites "
        "(ej. _\"dame un reporte\"_, _\"responde a Edgar\"_, _\"cambia a modo 24/7\"_, _\"detén el vigía\"_).\n\n"
        "🌐 Panel local: `http://127.0.0.1:18795`"
    )
    return tg_api(
        "sendMessage",
        {
            "chat_id": chat_id,
            "text": msg,
            "parse_mode": "Markdown",
            "reply_markup": MENU_KEYBOARD,
        },
    )


def _set_mode(new_mode: str) -> str:
    cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
    cfg["modo"] = new_mode
    CFG_PATH.write_text(json.dumps(cfg, indent=2, ensure_ascii=False), encoding="utf-8")
    hc.record_event("telegram_commander", "mode_changed", new_mode, "ok", {"source": "telegram"})
    return f"✅ Modo actualizado a `{new_mode}` en `meta_business.json`."


def _pc_status() -> str:
    du = shutil.disk_usage(os.path.expanduser("~"))
    disk_pct = round((du.used / du.total) * 100, 1)
    mem_t, mem_a = 1, 1
    for line in pathlib.Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemTotal:"):
            mem_t = int(line.split()[1])
        elif line.startswith("MemAvailable:"):
            mem_a = int(line.split()[1])
    ram_pct = round(((mem_t - mem_a) / max(mem_t, 1)) * 100, 1)
    avail_gb = round(mem_a / (1024 * 1024), 1)

    def alive(pat: str) -> str:
        r = subprocess.run(["pgrep", "-f", pat], capture_output=True, text=True)
        return "🟢 ACTIVO" if r.stdout.strip() else "🔴 DETENIDO"

    return (
        "💻 *Estado del Nodo Local (Void Linux)*\n"
        f"• RAM en uso: `{ram_pct}%` (`{avail_gb} GB` libres)\n"
        f"• Disco `/`: `{disk_pct}%` usado\n"
        f"• Gateway OpenClaw: {alive('openclaw-gateway')}\n"
        f"• Panel Mission Control (18795): {alive('panel/server.py')}\n"
        f"• Vigía Automático: {alive('meta_instant_watcher.py')}"
    )


def _report_summary() -> str:
    hc.init_db()
    cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
    with hc.get_conn() as conn:
        total = conn.execute("SELECT COUNT(*) FROM leads").fetchone()[0]
        pend_rows = conn.execute("SELECT nombre, canal, ultimo_mensaje FROM leads WHERE pendiente LIKE 'SI%' ORDER BY ultima_actualizacion DESC LIMIT 8").fetchall()
        sent_1h = conn.execute(
            "SELECT COUNT(*) FROM outbox WHERE channel IN ('meta_inbox','meta_comment') AND status='SENT' AND updated_at >= ?",
            ((dt.datetime.now(LIMA_TZ) - dt.timedelta(hours=1)).isoformat(timespec="seconds"),),
        ).fetchone()[0]
    lines = [
        "📊 *Reporte Instantáneo — Posgrado UNAC*",
        f"• Modo actual: `{cfg.get('modo')}`",
        f"• WhatsApp oficial: `{', '.join(cfg.get('whatsapp_oficial', ['+51 900 000 000']))}`",
        f"• Leads totales: `{total}` · Pendientes: `{len(pend_rows)}`",
        f"• Rate limit (1h): `{sent_1h}/{cfg.get('max_respuestas_por_hora', 20)}`",
    ]
    if pend_rows:
        lines.append("\n*Pendientes por responder:*")
        for r in pend_rows:
            lines.append(f"• *{r['nombre']}* ({r['canal']}): _{str(r['ultimo_mensaje'])[:75]}_")
    else:
        lines.append("\n✅ Bandeja al día, sin pendientes.")
    return "\n".join(lines)


def _models_summary() -> str:
    oc = json.loads(OPENCLAW_JSON.read_text(encoding="utf-8"))
    lines = ["🤖 *Topología Multi-Modelo OpenClaw*"]
    for aid, adata in oc.get("agents", {}).get("entries", {}).items():
        lines.append(f"• `{aid}` → `{adata.get('model', {}).get('primary', '-')}`")
    return "\n".join(lines)


def _logs_summary() -> str:
    err_dir = HUB / "memorias" / "errors_log"
    entries = []
    for cat in ("answers", "writing", "analysis", "system"):
        f = err_dir / cat / "action_log.jsonl"
        if f.exists():
            for line in f.read_text(encoding="utf-8").splitlines()[-10:]:
                if line.strip():
                    try:
                        entries.append(json.loads(line))
                    except Exception:
                        pass
    entries.sort(key=lambda x: str(x.get("timestamp", "")), reverse=True)
    if not entries:
        return "⚠️ Sin registros en `memorias/errors_log/` aún."
    lines = ["⚠️ *Últimos Registros QA / Delegación*"]
    for e in entries[:8]:
        lines.append(f"• `{e.get('agent')}` [{e.get('category')}] → `{e.get('model_type')}` · *{e.get('result')}* ({e.get('target')})")
    return "\n".join(lines)


def handle_intent(text: str, send_reply: bool = False) -> dict:
    low = text.strip().lower()
    reply = ""

    if any(k in low for k in ("/menu", "mostrar menú", "mostrar menu", "botones", "ayuda", "/start")):
        res = send_menu()
        return {"ok": res.get("ok", False), "intent": "menu", "reply": "Menú con botones enviado a Telegram."}

    if any(k in low for k in ("/pc", "estado pc", "ram", "disco", "servicios", "procesos")):
        reply = _pc_status()
        intent = "pc_status"
    elif any(k in low for k in ("/modelos", "modelos", "agentes", "apis")):
        reply = _models_summary()
        intent = "models"
    elif any(k in low for k in ("/errores", "logs", "qa", "entrenamiento")):
        reply = _logs_summary()
        intent = "logs_qa"
    elif any(k in low for k in ("pausar", "pausa", "deten respuestas", "solo lectura")):
        reply = _set_mode("pausado")
        intent = "mode_pausado"
    elif any(k in low for k in ("24/7", "pasada_automatizada", "automatico total", "automático total", "modo 24")):
        reply = _set_mode("pasada_automatizada")
        intent = "mode_24_7"
    elif any(k in low for k in ("horario laboral", "horario fluido")):
        reply = _set_mode("automatico_horario_laboral")
        intent = "mode_work_hours"
    elif any(k in low for k in ("manual", "supervision", "supervisión")):
        reply = _set_mode("supervision_interactiva")
        intent = "mode_manual"
    elif any(k in low for k in ("detener vigía", "detener vigia", "parar vigía", "parar vigia")):
        subprocess.run([str(SCRIPTS / "openclaw_supervisor.sh"), "stop-watcher"], capture_output=True)
        reply = "🔴 Vigía Automático (`meta_instant_watcher.py`) detenido y pausado."
        intent = "watcher_stop"
    elif any(k in low for k in ("iniciar vigía", "iniciar vigia", "arrancar vigía", "prender vigia")):
        subprocess.run([str(SCRIPTS / "openclaw_supervisor.sh"), "restart-watcher"], capture_output=True)
        reply = "🟢 Vigía Automático (`meta_instant_watcher.py`) iniciado en segundo plano."
        intent = "watcher_start"
    elif any(k in low for k in ("/escanear", "escanear", "escanea", "revisa inbox", "revisa mensajes", "fan-out")):
        job_id = hc.enqueue_job("meta_scan_orchestrate", target="inbox", payload={"source": "telegram"}, priority=1)
        hc.record_event("telegram_commander", "cycle_orchestrate_start", "inbox", "running", {"job_id": job_id, "source": "telegram"})
        reply = f"🔍 Escaneo inmediato encolado (`job #{job_id}`). El Vigía lo ejecutará en segundos y podrás verlo en vivo en el panel."
        intent = "scan_now"
    elif any(k in low for k in ("/responder", "responder", "responde")):
        m = re.search(r"respond(?:e|er)\s+a\s+([a-zA-ZáéíóúÁÉÍÓÚñÑ\s]{2,40})", text)
        if m:
            contact = m.group(1).strip()
            job_id = hc.enqueue_job("meta_reply", target=contact, payload={"contact": contact, "source": "telegram"}, priority=1)
            reply = f"✉️ Respuesta automática para *{contact}* encolada (`job #{job_id}`) con delegación multi-modelo."
            intent = "reply_contact"
        else:
            hc.init_db()
            with hc.get_conn() as conn:
                pends = [r["nombre"] for r in conn.execute("SELECT nombre FROM leads WHERE pendiente LIKE 'SI%' LIMIT 5").fetchall()]
            if not pends:
                reply = "✅ No hay contactos pendientes por responder en este momento."
            else:
                ids = [hc.enqueue_job("meta_reply", target=c, payload={"contact": c, "source": "telegram"}, priority=1) for c in pends]
                reply = f"✉️ Encoladas `{len(ids)}` respuestas pendientes: {', '.join(pends)}."
            intent = "reply_pending"
    else:
        reply = _report_summary()
        intent = "report"

    if send_reply and reply:
        _, chat_id = load_telegram_creds()
        try:
            tg_api("sendMessage", {"chat_id": chat_id, "text": reply, "parse_mode": "Markdown", "reply_markup": MENU_KEYBOARD})
        except Exception:
            tg_api("sendMessage", {"chat_id": chat_id, "text": reply, "reply_markup": MENU_KEYBOARD})

    return {"ok": True, "intent": intent, "reply": reply}


def main() -> int:
    parser = argparse.ArgumentParser(description="Telegram Commander & Menu para OpenClaw Hub")
    parser.add_argument("--register-commands", action="store_true")
    parser.add_argument("--send-menu", action="store_true")
    parser.add_argument("--intent", default="")
    parser.add_argument("--send-reply", action="store_true")
    args = parser.parse_args()

    out: dict = {}
    if args.register_commands:
        out["register_commands"] = register_commands()
    if args.send_menu:
        out["send_menu"] = send_menu()
    if args.intent:
        out["intent_result"] = handle_intent(args.intent, send_reply=args.send_reply)
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
