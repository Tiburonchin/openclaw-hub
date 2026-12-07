#!/usr/bin/env python3
"""OpenClaw Mission Control — Panel Ejecutivo en Tiempo Real (SSE + Iconos SVG + Gráficas Animadas).

Sin emojis, 100% vectorizado (iconos SVG estilo Lucide), gráficas SVG animadas en tiempo real
y streaming push vía Server-Sent Events (SSE /api/stream) sobre SQLite WAL (openclaw_hub.db).
"""

from __future__ import annotations

import datetime as dt
import http.server
import json
import os
import pathlib
import shutil
import socket
import socketserver
import sqlite3
import subprocess
import sys
import time
from urllib.parse import parse_qs, urlparse

SCRIPTS_DIR = pathlib.Path(__file__).resolve().parent.parent / "scripts"
sys.path.insert(0, str(SCRIPTS_DIR))
import hub_core as hc  # noqa: E402

HUB = pathlib.Path(os.environ.get("OPENCLAW_HUB_DIR", str(pathlib.Path(__file__).resolve().parent.parent)))
CFG_PATH = HUB / "config" / "meta_business.json"
GERENTE_CFG_PATH = pathlib.Path(os.environ.get("OPENCLAW_HOME", str(pathlib.Path.home() / ".openclaw"))) / "config/agents_config.json"
ERRORS_LOG_DIR = HUB / "memorias" / "errors_log"
ACTIVITY_LOG_PATH = HUB / "logs" / "actividad.jsonl"
OPENCLAW_JSON = pathlib.Path(os.environ.get("OPENCLAW_HOME", str(pathlib.Path.home() / ".openclaw"))) / "openclaw.json"
AGENTS_DIR = pathlib.Path(os.environ.get("OPENCLAW_HOME", str(pathlib.Path.home() / ".openclaw"))) / "agents"
LIMA_TZ = dt.timezone(dt.timedelta(hours=-5))
PORT = 18795


_CPU_PREV: tuple[int, int] | None = None
_VITALS_HISTORY: list[dict] = []


def _read_cpu_pct() -> float:
    global _CPU_PREV
    try:
        parts = pathlib.Path("/proc/stat").read_text().splitlines()[0].split()[1:]
        vals = [int(x) for x in parts[:8]]
        idle = vals[3] + vals[4]
        total = sum(vals)
        if _CPU_PREV is None:
            _CPU_PREV = (idle, total)
            return 0.0
        d_idle = idle - _CPU_PREV[0]
        d_total = max(total - _CPU_PREV[1], 1)
        _CPU_PREV = (idle, total)
        return round((1.0 - (d_idle / d_total)) * 100.0, 1)
    except Exception:
        return 0.0


def _read_temp_c() -> float | None:
    try:
        for p in sorted(pathlib.Path("/sys/class/thermal").glob("thermal_zone*/temp")):
            val = int(p.read_text().strip())
            if 10000 <= val <= 115000:
                return round(val / 1000.0, 1)
    except Exception:
        pass
    return None


def get_system_vitals() -> dict:
    du = shutil.disk_usage(os.path.expanduser("~"))
    disk_pct = round((du.used / du.total) * 100, 1)
    mem_total, mem_avail = 1, 1
    try:
        for line in pathlib.Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                mem_total = int(line.split()[1])
            elif line.startswith("MemAvailable:"):
                mem_avail = int(line.split()[1])
    except Exception:
        pass
    ram_pct = round(((mem_total - mem_avail) / max(mem_total, 1)) * 100, 1)
    cpu_pct = _read_cpu_pct()
    load_1m = 0.0
    try:
        load_1m = round(float(pathlib.Path("/proc/loadavg").read_text().split()[0]), 2)
    except Exception:
        pass
    temp_c = _read_temp_c()
    snap = {
        "ts": dt.datetime.now(LIMA_TZ).strftime("%H:%M:%S"),
        "cpu_pct": cpu_pct,
        "ram_pct": ram_pct,
        "ram_used_pct": ram_pct,
        "ram_used_gb": round((mem_total - mem_avail) / (1024 * 1024), 1),
        "ram_total_gb": round(mem_total / (1024 * 1024), 1),
        "ram_avail_gb": round(mem_avail / (1024 * 1024), 1),
        "disk_pct": disk_pct,
        "disk_used_pct": disk_pct,
        "load_1m": load_1m,
        "temp_c": temp_c,
    }
    _VITALS_HISTORY.append({"ts": snap["ts"], "cpu": cpu_pct, "ram": ram_pct})
    if len(_VITALS_HISTORY) > 40:
        del _VITALS_HISTORY[:-40]
    snap["history"] = list(_VITALS_HISTORY)
    return snap


def get_recent_ai_traces(limit: int = 10) -> list[dict]:
    """Lee trazas reales de actividad/razonamiento de agentes y del Blackboard SQLite."""
    traces: list[dict] = []
    try:
        with hc.get_conn() as conn:
            rows = conn.execute(
                "SELECT ts, agent, action, target, status, meta_json FROM events ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            for r in rows:
                meta = {}
                try:
                    meta = json.loads(r["meta_json"] or "{}")
                except Exception:
                    pass
                detail = ", ".join(f"{k}={v}" for k, v in list(meta.items())[:3])
                traces.append(
                    {
                        "agent": r["agent"],
                        "role": r["action"],
                        "ts": r["ts"],
                        "status": r["status"],
                        "snippet": f"Objetivo: {r['target']}" + (f" · {detail}" if detail else ""),
                    }
                )
    except Exception:
        pass
    return traces[:limit]


def _compute_work_hours(cfg: dict, now: dt.datetime) -> tuple[bool, str]:
    hhmm = now.strftime("%H:%M")
    in_work = False
    work_label = f"Fuera de horario ({hhmm})"
    for w in cfg.get("horarios_atencion_fluida", []):
        if w.get("inicio", "08:00") <= hhmm <= w.get("fin", "13:00"):
            in_work = True
            work_label = f"Turno {w.get('turno', 'laboral')} ({w.get('inicio')}–{w.get('fin')})"
            break
    return in_work, work_label


def build_state() -> dict:
    hc.init_db()
    cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
    oc = json.loads(OPENCLAW_JSON.read_text(encoding="utf-8"))
    now = dt.datetime.now(LIMA_TZ)
    in_work, work_label = _compute_work_hours(cfg, now)

    agents_list = []
    for aid, adata in oc.get("agents", {}).get("entries", {}).items():
        agents_list.append(
            {
                "id": aid,
                "name": adata.get("identity", {}).get("name", aid),
                "role": adata.get("description", ""),
                "model": adata.get("model", {}).get("primary", "-"),
                "subagents": adata.get("subagents", {}).get("allowAgents", []),
            }
        )

    with hc.get_conn() as conn:
        leads = [dict(r) for r in conn.execute("SELECT * FROM leads ORDER BY ultima_actualizacion DESC").fetchall()]
        events = [dict(r) for r in conn.execute("SELECT * FROM events ORDER BY id DESC LIMIT 24").fetchall()]
        outbox = [dict(r) for r in conn.execute("SELECT channel, target, status, attempts, last_error, error_code, next_retry_at, priority, updated_at FROM outbox ORDER BY updated_at DESC LIMIT 20").fetchall()]
        outbox_counts = {r["status"]: r["c"] for r in conn.execute("SELECT status, COUNT(*) AS c FROM outbox GROUP BY status").fetchall()}
        queue_rows = [dict(r) for r in conn.execute("SELECT id, job_type, target, status, created_at FROM browser_queue ORDER BY id DESC LIMIT 10").fetchall()]
        cache_row = conn.execute("SELECT COUNT(*) AS entries, COALESCE(SUM(hits), 0) AS hits FROM faq_cache").fetchone()
        one_hour_ago = (now - dt.timedelta(hours=1)).isoformat(timespec="seconds")
        sent_hour = conn.execute(
            "SELECT COUNT(*) AS c FROM outbox WHERE channel IN ('meta_inbox', 'meta_comment') AND status='SENT' AND updated_at >= ?",
            (one_hour_ago,),
        ).fetchone()["c"]

    c_new = sum(1 for l in leads if str(l.get("pendiente", "")).startswith("SI") and l.get("tipo_contacto") == "NUEVO")
    c_ret = sum(1 for l in leads if str(l.get("pendiente", "")).startswith("SI") and l.get("tipo_contacto") == "VOLVIO_A_ESCRIBIR")
    c_manual = sum(1 for l in leads if l.get("estado_chat") == "MANUAL_REVIEW" or str(l.get("requiere_asistencia_especializada", "")).upper() == "SI")
    c_done = sum(1 for l in leads if not str(l.get("pendiente", "")).startswith("SI") and l.get("estado_chat") != "MANUAL_REVIEW")

    activity_series = []
    for ev in reversed(events[:14]):
        st = str(ev.get("status", "ok")).lower()
        val = 100 if st == "ok" else (65 if st == "running" else 28)
        activity_series.append({"label": ev["action"][:14], "val": val, "status": st})

    gw_token = oc.get("gateway", {}).get("auth", {}).get("token", "")
    openclaw_ui_url = f"http://127.0.0.1:18789/#token={gw_token}" if gw_token else "http://127.0.0.1:18789/"

    lw_status = get_live_window_status()
    latest_ev = events[0] if events else {}
    running_procs = _detect_running_tasks()
    running_job = next((q for q in queue_rows if q.get("status") in ("RUNNING", "PENDING")), None)
    act = str(latest_ev.get("action", ""))
    st_ev = str(latest_ev.get("status", "ok")).lower()
    is_running_now = bool(running_procs) or bool(running_job) or st_ev == "running"
    stage = 0
    active_label = "En espera"
    active_agent = latest_ev.get("agent", "secretario")
    if running_procs:
        top_p = running_procs[-1]
        stage = top_p["stage"]
        active_label = f"Ejecutando: {top_p['label']}"
        active_agent = top_p["agent"]
    elif running_job or st_ev == "running":
        jt = str((running_job or {}).get("job_type", act))
        if "reply" in jt or "envio" in act:
            stage = 4
            active_label = "Ejecutando: Envío de respuesta"
        elif "orchestrate" in jt or "scan" in act:
            stage = 1
            active_label = "Ejecutando: Escaneo Inbox"
        else:
            stage = 2
            active_label = "Ejecutando: Delegación IA"
    elif "done" in act or "completed" in act or "envio" in act:
        stage = 5
        active_label = "Ciclo completado"
    elif "scan" in act:
        stage = 5 if lw_status.get("active") else 2
        active_label = "Escaneo al día"

    live_cycle = {
        "event_id": latest_ev.get("id", 0),
        "active": is_running_now or bool(lw_status.get("active")),
        "running": is_running_now,
        "running_procs": running_procs,
        "label": active_label,
        "stage": stage,
        "agent": active_agent,
        "action": act or "idle",
        "target": (running_job or {}).get("target") or latest_ev.get("target", "meta-business"),
        "status": "running" if is_running_now else st_ev,
        "ts": latest_ev.get("ts", ""),
        "live_window": lw_status,
    }

    with hc.get_conn() as conn:
        pending_comments = conn.execute("SELECT COUNT(*) AS c FROM fb_comments WHERE status='PENDING' AND COALESCE(page_already_replied,0)=0").fetchone()["c"]
        done_comments_h = conn.execute("SELECT COUNT(*) AS c FROM fb_comment_actions WHERE created_at >= ?", (one_hour_ago,)).fetchone()["c"]
        comment_intents = [dict(r) for r in conn.execute("SELECT intent_type, COUNT(*) AS c FROM fb_comments GROUP BY intent_type ORDER BY c DESC").fetchall()]
        comment_topics = [dict(r) for r in conn.execute("SELECT post_topic, COUNT(*) AS c FROM fb_posts GROUP BY post_topic ORDER BY c DESC").fetchall()]
        recent_comment_actions = [dict(r) for r in conn.execute("SELECT autor, action_type, reply_text, model_used, created_at FROM fb_comment_actions ORDER BY id DESC LIMIT 12").fetchall()]
        recent_outbox_replies = [dict(r) for r in conn.execute("SELECT channel, target, payload_json, status, last_error, error_code, attempts, next_retry_at, updated_at FROM outbox WHERE status IN ('SENT','FAILED','PENDING','DRAFTED','SENDING','RETRY_WAIT','MANUAL_REVIEW','CANCELLED_ALREADY_SENT') ORDER BY updated_at DESC LIMIT 14").fetchall()]
        model_stats = [dict(r) for r in conn.execute("SELECT model_spec, provider, calls_total, calls_hour, tokens_in, tokens_out, avg_latency_ms, last_429_epoch FROM model_usage_stats ORDER BY calls_total DESC LIMIT 8").fetchall()]
        agent_timings = [dict(r) for r in conn.execute("SELECT agent, COUNT(*) AS runs, MAX(ts) AS last_ts FROM events GROUP BY agent ORDER BY runs DESC LIMIT 8").fetchall()]
    kb_meta = {"pages_count": 0, "programs_count": 0, "costs_count": 0, "last_sync_utc": ""}
    kb_db = pathlib.Path(os.environ.get("OPENCLAW_HOME", str(pathlib.Path.home() / ".openclaw"))) / "knowledge/posgradounac/kb.sqlite"
    if kb_db.exists():
        try:
            with sqlite3.connect(str(kb_db), timeout=3.0) as kconn:
                for k, v in kconn.execute("SELECT key, value FROM kb_meta").fetchall():
                    kb_meta[k] = v
        except Exception:
            pass
    if not model_stats:
        # Backfill visual desde action_log.jsonl si aún no hay registros nuevos en model_usage_stats
        hist_models: dict[str, dict] = {}
        for p in sorted(ERRORS_LOG_DIR.glob("*/action_log.jsonl")):
            for line in p.read_text(encoding="utf-8", errors="replace").splitlines()[-80:]:
                try:
                    d_log = json.loads(line)
                    ms = d_log.get("model_used") or d_log.get("model_type") or ""
                    if not ms:
                        continue
                    prov = ms.split("/", 1)[0] if "/" in ms else "groq"
                    cur = hist_models.setdefault(ms, {"model_spec": ms, "provider": prov, "calls_total": 0, "calls_hour": 0, "tokens_in": 0, "tokens_out": 0, "avg_latency_ms": 0.0, "_sum_ms": 0.0})
                    cur["calls_total"] += 1
                    cur["tokens_in"] += int(d_log.get("tokens_in") or 0)
                    cur["tokens_out"] += int(d_log.get("tokens_out") or 0)
                    cur["_sum_ms"] += float(d_log.get("duration_seconds") or 1.4) * 1000.0
                except Exception:
                    pass
        for v in hist_models.values():
            v["avg_latency_ms"] = round(v["_sum_ms"] / max(v["calls_total"], 1), 1)
            del v["_sum_ms"]
        model_stats = sorted(hist_models.values(), key=lambda x: x["calls_total"], reverse=True)
    ccfg = cfg.get("comentarios_config", {"modo": "goteo_gradual", "max_por_hora": 3})
    gw_alive = _service_alive(18789, "openclaw-gateway|openclaw gateway")
    emb_alive = _service_alive(18805, "local_embeddings_server.py")
    watcher_pids_now = _find_pids("meta_instant_watcher.py")
    if watcher_pids_now:
        _WATCHER_FAIL_STREAK["count"] = 0
        watcher_alive = True
    else:
        _WATCHER_FAIL_STREAK["count"] = _WATCHER_FAIL_STREAK.get("count", 0) + 1
        watcher_alive = _WATCHER_FAIL_STREAK["count"] < 3 and not pathlib.Path("/tmp/openclaw_watcher.paused").exists()
    browser_alive = _port_open(18801, retries=1)

    # Errores recientes (<10 min) independientes por agente (solo si el último evento del agente falló).
    # Nota: un evento exitoso de 'scanner' (meta_inbox_scan ok) también limpia un error previo de 'auto_worker'.
    agent_errors: dict[str, str] = {}
    cutoff_err = (now - dt.timedelta(minutes=10)).isoformat(timespec="seconds")
    seen_agent_ev: set[str] = set()
    latest_scanner_ok_ts = ""
    for ev in events:
        if str(ev.get("agent") or "") == "scanner" and str(ev.get("status") or "").lower() == "ok":
            latest_scanner_ok_ts = str(ev.get("ts") or "")
            break
    for ev in events:
        ag = str(ev.get("agent") or "")
        if not ag or ag in seen_agent_ev:
            continue
        seen_agent_ev.add(ag)
        ev_ts = str(ev.get("ts") or "")
        if ag == "auto_worker" and latest_scanner_ok_ts and latest_scanner_ok_ts > ev_ts:
            continue
        if ev_ts >= cutoff_err and str(ev.get("status") or "").lower() in ("failed", "error"):
            try:
                m = json.loads(ev.get("meta_json") or "{}")
                err_txt = str(m.get("error") or m.get("err") or ev.get("action") or "error")[:80]
            except Exception:
                err_txt = str(ev.get("action") or "error")[:80]
            agent_errors[ag] = err_txt

    services_health = {
        "gateway": gw_alive,
        "watcher": watcher_alive,
        "comments_active": str(ccfg.get("modo", "automatico_horario_laboral")).lower() not in ("pausado", "supervision_interactiva"),
        "browser": browser_alive,
        "embeddings": emb_alive,
        "agent_errors": agent_errors,
    }

    import meta_control_supervisor as sup

    return {
        "ts": now.strftime("%Y-%m-%d %H:%M:%S America/Lima"),
        "modo": cfg.get("modo", "automatico_horario_laboral"),
        "in_work_hours": in_work,
        "work_label": work_label,
        "openclaw_ui_url": openclaw_ui_url,
        "vitals": get_system_vitals(),
        "rate_limit": {"used_hour": sent_hour, "max_hour": int(cfg.get("max_respuestas_por_hora", 20))},
        "faq_cache": {"entries": cache_row["entries"], "hits": cache_row["hits"]},
        "chart_leads": {"nuevos": c_new, "volvieron": c_ret, "atendidos": c_done, "manual_review": c_manual, "total": len(leads)},
        "supervisor_v4": {
            "arquitectura_v4": bool(cfg.get("arquitectura_v4", True)),
            "viewport": cfg.get("viewport", {"width": 1920, "height": 1080}),
            "pacing_multiplier": sup.compute_adaptive_pacing_multiplier(),
            "max_attempts": sup.MAX_ATTEMPTS,
            "outbox_counts": {
                "DRAFTED": outbox_counts.get("DRAFTED", 0),
                "SENDING": outbox_counts.get("SENDING", 0),
                "RETRY_WAIT": outbox_counts.get("RETRY_WAIT", 0),
                "MANUAL_REVIEW": outbox_counts.get("MANUAL_REVIEW", 0),
                "CANCELLED_ALREADY_SENT": outbox_counts.get("CANCELLED_ALREADY_SENT", 0),
                "SENT": outbox_counts.get("SENT", 0),
                "FAILED": outbox_counts.get("FAILED", 0),
            },
        },
        "chart_activity": activity_series,
        "agents": agents_list,
        "agent_timings": agent_timings,
        "leads": leads,
        "events": events[:16],
        "outbox": outbox,
        "queue": queue_rows,
        "ai_traces": get_recent_ai_traces(12),
        "live_window": lw_status,
        "live_cycle": live_cycle,
        "services_health": services_health,
        "comments_summary": {"modo": ccfg.get("modo", "automatico_horario_laboral"), "pending": pending_comments, "done_hour": done_comments_h, "max_hour": int(ccfg.get("max_por_hora", 6)), "intents": comment_intents, "topics": comment_topics},
        "kb_summary": kb_meta,
        "recent_replies_live": {"inbox": recent_outbox_replies, "comments": recent_comment_actions},
        "model_usage_stats": model_stats,
    }


# ==============================================================================
# Endpoints de logs de errores, training data y live window
# ==============================================================================
ERROR_LOGS: dict[str, list[dict]] = {}
TRAINING_DATA: dict[str, list[dict]] = {}
LIVE_WINDOW_STATUS: dict = {"active": False, "minutes_remaining": 0}


def _load_disk_error_logs(category: str | None = None) -> list[dict]:
    """Lee entradas JSONL reales desde memorias/errors_log/<category>/action_log.jsonl."""
    entries: list[dict] = []
    if not ERRORS_LOG_DIR.exists():
        return entries
    cats = [category] if category else ["writing", "analysis", "answers", "system"]
    for cat in cats:
        log_file = ERRORS_LOG_DIR / cat / "action_log.jsonl"
        if not log_file.exists():
            continue
        try:
            for line in log_file.read_text(encoding="utf-8").splitlines():
                line = line.strip()
                if not line:
                    continue
                item = json.loads(line)
                item.setdefault("category", cat)
                entries.append(item)
        except Exception:
            continue
    return entries


def add_error_log(entry: dict) -> None:
    """Add an error log entry to the in-memory store."""
    category = entry.get("category", "system")
    ERROR_LOGS.setdefault(category, []).append(entry)
    if len(ERROR_LOGS[category]) > 100:
        ERROR_LOGS[category] = ERROR_LOGS[category][-100:]


def add_training_data(entry: dict) -> None:
    """Add entry to training data store."""
    if entry not in TRAINING_DATA.get("entries", []):
        TRAINING_DATA.setdefault("entries", []).append(entry)


def get_live_window_status() -> dict:
    """Return current live window status from memorias/live_window.json or memory."""
    lw_file = HUB / "memorias" / "live_window.json"
    if lw_file.exists():
        try:
            data = json.loads(lw_file.read_text(encoding="utf-8"))
            exp_str = data.get("expires_at")
            if exp_str:
                exp = dt.datetime.fromisoformat(exp_str)
                now = dt.datetime.now(LIMA_TZ)
                rem = int((exp - now).total_seconds())
                if rem > 0:
                    return {
                        "active": True,
                        "seconds_remaining": rem,
                        "minutes_remaining": round(rem / 60, 1),
                        "last_contact": data.get("last_contact", ""),
                        "model_type": data.get("model_type", ""),
                    }
                return {"active": False, "seconds_remaining": 0, "minutes_remaining": 0}
        except Exception:
            pass
    return LIVE_WINDOW_STATUS


_PORT_FAIL_STREAK: dict[int, int] = {}
_WATCHER_FAIL_STREAK: dict[str, int] = {"count": 0}


def _invalidate_proc_cache() -> None:
    _PROC_CACHE["ts"] = 0.0


def _port_open(port: int, retries: int = 2) -> bool:
    for _ in range(retries):
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.6):
                _PORT_FAIL_STREAK[port] = 0
                return True
        except OSError:
            pass
    _PORT_FAIL_STREAK[port] = _PORT_FAIL_STREAK.get(port, 0) + 1
    return False


def _service_alive(port: int, proc_pattern: str = "") -> bool:
    """Verifica servicio por puerto con tolerancia anti-parpadeo (requiere 2 fallos seguidos si el PID sigue vivo)."""
    if _port_open(port, retries=1):
        return True
    if proc_pattern and _find_pids(proc_pattern):
        return _PORT_FAIL_STREAK.get(port, 0) < 3
    return False


def get_mcp_and_skills_status() -> dict:
    """Lee servidores MCP, proveedores de modelos, skills locales y estado de puertos OpenClaw."""
    oc = {}
    try:
        oc = json.loads(OPENCLAW_JSON.read_text(encoding="utf-8"))
    except Exception:
        pass

    mcp_servers = []
    for name, cfg in oc.get("mcp", {}).get("servers", {}).items():
        mcp_servers.append({
            "name": name,
            "command": cfg.get("command", cfg.get("url", "stdio")),
            "status": "online" if name != "meta-facebook" or _port_open(18801) else "standby",
        })

    providers = []
    for pname, pcfg in oc.get("models", {}).get("providers", {}).items():
        models_list = pcfg.get("models", [])
        providers.append({
            "name": pname,
            "models_count": len(models_list) if isinstance(models_list, list) else len(models_list.keys()) if isinstance(models_list, dict) else 0,
        })

    skills_set = set()
    skill_dirs = list(oc.get("skills", {}).get("load", {}).get("extraDirs", [])) + [
        os.path.join(os.path.expanduser("~"), ".openclaw/skills"),
        os.path.join(os.path.expanduser("~"), "Proyectos/openclaw-hub/skills"),
    ]
    for sdir_str in skill_dirs:
        sdir = pathlib.Path(sdir_str)
        if sdir.exists():
            for item in sorted(sdir.iterdir()):
                if item.is_dir() and not item.name.startswith("."):
                    skills_set.add(item.name)
    skills = sorted(skills_set)

    return {
        "ok": True,
        "gateway_port": oc.get("gateway", {}).get("port", 18789),
        "gateway_online": _port_open(int(oc.get("gateway", {}).get("port", 18789))),
        "chromium_online": _port_open(18801),
        "mcp_servers": mcp_servers,
        "providers": providers,
        "skills": skills,
    }


_PROC_CACHE: dict[str, object] = {"ts": 0.0, "entries": []}


def _scan_proc_cmdlines() -> list[tuple[int, str]]:
    """Escanea /proc/<pid>/cmdline en Python puro (0 forks de pgrep) con caché de 1s."""
    now = time.monotonic()
    if now - float(_PROC_CACHE["ts"]) < 1.0:
        return _PROC_CACHE["entries"]  # type: ignore[return-value]
    entries: list[tuple[int, str]] = []
    my_pid = os.getpid()
    proc_root = pathlib.Path("/proc")
    try:
        for p in proc_root.iterdir():
            name = p.name
            if not name.isdigit():
                continue
            pid = int(name)
            if pid == my_pid:
                continue
            try:
                raw = (p / "cmdline").read_bytes()
                if raw:
                    cmd = raw.replace(b"\x00", b" ").decode("utf-8", errors="ignore").strip()
                    if cmd:
                        entries.append((pid, cmd))
            except OSError:
                continue
    except OSError:
        pass
    _PROC_CACHE["ts"] = now
    _PROC_CACHE["entries"] = entries
    return entries


def _detect_running_tasks() -> list[dict]:
    """Detecta procesos reales de OpenClaw actualmente en ejecución sin forks de subprocesos."""
    checks = [
        ("meta_inbox_scan.py", "Escaneo Inbox (0-tokens)", "fb_inbox", 1),
        ("meta_smart_responder.py", "IA & RAG Respuesta", "fb_inbox", 3),
        ("meta_browser_actor.py", "Browser Actor Único v4 (Outbox)", "fb_inbox", 4),
        ("meta_control_supervisor.py", "Supervisor Autorregulador v4", "secretario", 3),
        ("meta_human_send.py", "Envío Humano Meta (FB/IG)", "fb_inbox", 4),
        ("meta_comment_worker.py", "Goteo Comentarios FB/IG", "fb_comments", 3),
        ("meta_comments_scan.py", "Escaneo Comentarios FB/IG", "fb_comments", 1),
        ("meta_comment_send.py", "Respuesta/Reacción Comentario FB", "fb_comments", 4),
        ("posgrado_sync.py", "Sincronización Web posgradounac.edu.pe", "posgrado_kb", 1),
        ("kb_query.py", "Consulta Web-KB (kb.sqlite)", "posgrado_kb", 2),
        ("telegram_commander.py", "Comando Telegram", "secretario", 2),
    ]
    procs = _scan_proc_cmdlines()
    running: list[dict] = []
    for pat, label, agent, stage in checks:
        pids = [pid for pid, cmd in procs if pat in cmd]
        if pids:
            running.append({"script": pat, "label": label, "agent": agent, "stage": stage, "pids": pids})
    return running


def _find_pids(pattern: str) -> list[int]:
    return [pid for pid, cmd in _scan_proc_cmdlines() if pattern in cmd]


def get_services_status() -> dict:
    watcher_pids = _find_pids("meta_instant_watcher.py")
    gw_pids = _find_pids("openclaw-gateway")
    return {
        "ok": True,
        "services": [
            {"id": "watcher", "name": "Vigía Automático (meta_instant_watcher.py)", "running": bool(watcher_pids), "pids": watcher_pids},
            {"id": "gateway", "name": "OpenClaw Gateway (18789)", "running": _port_open(18789), "pids": gw_pids},
            {"id": "chromium", "name": "Chromium Headless Meta (18801)", "running": _port_open(18801), "pids": []},
            {"id": "embeddings", "name": "Embeddings Locales ONNX (18805)", "running": _port_open(18805), "pids": _find_pids("local_embeddings_server.py")},
            {"id": "panel", "name": "Mission Control Panel (18795)", "running": True, "pids": [int(pathlib.Path("/proc/self").resolve().name)]},
        ],
    }


def control_service(service_id: str, action: str) -> dict:
    if service_id == "watcher":
        pids = _find_pids("meta_instant_watcher.py")
        pause_flag = pathlib.Path("/tmp/openclaw_watcher.paused")
        if action in ("stop", "restart"):
            for pid in pids:
                try:
                    subprocess.run(["kill", str(pid)], timeout=3)
                except Exception:
                    pass
            time.sleep(0.4)
            if action == "stop":
                pause_flag.write_text("paused_from_panel\n", encoding="utf-8")
        if action in ("start", "restart"):
            try:
                pause_flag.unlink(missing_ok=True)
            except Exception:
                pass
            _invalidate_proc_cache()
            if not _find_pids("meta_instant_watcher.py"):
                w_log_dir = pathlib.Path.home() / ".openclaw" / "logs"
                w_log_dir.mkdir(parents=True, exist_ok=True)
                w_log_fh = (w_log_dir / "watcher.log").open("a", encoding="utf-8")
                subprocess.Popen(
                    [sys.executable, str(SCRIPTS_DIR / "meta_instant_watcher.py")],
                    stdout=w_log_fh,
                    stderr=w_log_fh,
                    start_new_session=True,
                )
                time.sleep(0.6)
        _invalidate_proc_cache()
        _WATCHER_FAIL_STREAK["count"] = 0
        hc.record_event("panel_control", f"service_{action}", "meta_instant_watcher", "ok", {"action": action})
        return {"ok": True, "service": service_id, "action": action, "status": get_services_status()}
    if service_id == "embeddings":
        pids = _find_pids("local_embeddings_server.py")
        if action in ("stop", "restart"):
            for pid in pids:
                try:
                    subprocess.run(["kill", str(pid)], timeout=3)
                except Exception:
                    pass
            time.sleep(0.4)
        if action in ("start", "restart"):
            _invalidate_proc_cache()
            if not _find_pids("local_embeddings_server.py"):
                emb_py = HUB / ".venv-embed" / "bin" / "python"
                py_bin = str(emb_py) if emb_py.exists() else sys.executable
                emb_log_dir = pathlib.Path.home() / ".openclaw" / "logs"
                emb_log_dir.mkdir(parents=True, exist_ok=True)
                emb_log_fh = (emb_log_dir / "embeddings.log").open("a", encoding="utf-8")
                subprocess.Popen(
                    [py_bin, str(SCRIPTS_DIR / "local_embeddings_server.py")],
                    stdout=emb_log_fh,
                    stderr=emb_log_fh,
                    start_new_session=True,
                )
                time.sleep(0.8)
        _invalidate_proc_cache()
        hc.record_event("panel_control", f"embeddings_{action}", "local_embeddings_server", "ok", {"action": action})
        return {"ok": True, "service": service_id, "action": action, "status": get_services_status()}
    if service_id == "marketing" and action == "evaluate":
        subprocess.Popen(
            [sys.executable, str(SCRIPTS_DIR / "meta_comment_worker.py"), "--evaluate-posts", "5", "--execute-evaluated", "--dry-run"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        hc.record_event("fb_comments", "marketing_eval_triggered", "5_posts", "running", {"source": "panel"})
        return {"ok": True, "service": "marketing", "action": "evaluate"}
    if service_id == "scanner" and action == "run":
        subprocess.Popen(
            [sys.executable, str(SCRIPTS_DIR / "meta_inbox_scan.py"), "--skip-comments"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        hc.record_event("panel_control", "manual_scan_triggered", "meta_inbox_scan", "running", {"source": "panel"})
        return {"ok": True, "service": "scanner", "action": "run"}
    if service_id == "kb_sync" and action == "run":
        kb_py = os.path.join(os.path.expanduser("~"), "Proyectos/openclaw-meta-posgrado/.venv/bin/python")
        py_bin = kb_py if pathlib.Path(kb_py).exists() else sys.executable
        subprocess.Popen(
            [py_bin, os.path.join(os.path.expanduser("~"), "Proyectos/openclaw-meta-posgrado/posgrado_sync.py")],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        hc.record_event("posgrado_kb", "kb_sync_triggered", "posgradounac.edu.pe", "running", {"source": "panel"})
        return {"ok": True, "service": "kb_sync", "action": "run"}
    if service_id == "supervisor" and action == "reconcile":
        import meta_control_supervisor as sup

        res = sup.reconcile_stale_outbox()
        hc.record_event("supervisor_v4", "manual_reconcile", "outbox", "ok", res)
        return {"ok": True, "service": "supervisor", "action": "reconcile", **res}
    if service_id == "actor_v4" and action == "drain":
        subprocess.Popen(
            [sys.executable, str(SCRIPTS_DIR / "meta_browser_actor.py"), "--max-items", "8"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        hc.record_event("browser_actor_v4", "manual_drain_triggered", "outbox", "running", {"source": "panel"})
        return {"ok": True, "service": "actor_v4", "action": "drain"}
    return {"ok": False, "error": f"Acción no soportada: {service_id}/{action}"}


def get_full_logs(source: str = "all", query: str = "", limit: int = 120) -> list[dict]:
    items: list[dict] = []
    q = query.strip().lower()
    if source in ("all", "actividad") and ACTIVITY_LOG_PATH.exists():
        for line in ACTIVITY_LOG_PATH.read_text(encoding="utf-8", errors="replace").splitlines()[-limit:]:
            line = line.strip()
            if not line:
                continue
            try:
                d = json.loads(line)
                d["_source"] = "actividad.jsonl"
                items.append(d)
            except Exception:
                pass
    if source in ("all", "errors"):
        for e in _load_disk_error_logs(None)[-limit:]:
            e["_source"] = f"errors_log/{e.get('category', 'system')}"
            items.append(e)
    if source in ("all", "agents"):
        for ag in _list_memory_folder("agents"):
            for lg in ag.get("logs", [])[:30]:
                lg["_source"] = f"agents/{ag['id']}"
                items.append(lg)
    if source in ("all", "events"):
        try:
            with hc.get_conn() as conn:
                for r in conn.execute("SELECT ts, agent, action, target, status, meta_json FROM events ORDER BY id DESC LIMIT ?", (limit,)).fetchall():
                    items.append({
                        "timestamp": r["ts"],
                        "agent": r["agent"],
                        "action": r["action"],
                        "target": r["target"],
                        "result": r["status"],
                        "meta": r["meta_json"],
                        "_source": "sqlite/events",
                    })
        except Exception:
            pass
    if q:
        items = [it for it in items if q in json.dumps(it, ensure_ascii=False).lower()]
    items.sort(key=lambda x: str(x.get("timestamp", "")), reverse=True)
    return items[:limit]


def _list_memory_folder(kind: str) -> list[dict]:
    """Lista carpetas en memorias/agents o memorias/sessions con su config.json y últimos logs."""
    base = HUB / "memorias" / kind
    base.mkdir(parents=True, exist_ok=True)
    items: list[dict] = []
    for p in sorted(base.iterdir()):
        if not p.is_dir():
            continue
        cfg_data = {}
        cfg_file = p / "config.json"
        if cfg_file.exists():
            try:
                cfg_data = json.loads(cfg_file.read_text(encoding="utf-8"))
            except Exception:
                pass
        logs: list[dict] = []
        log_file = p / "action_log.jsonl"
        if log_file.exists():
            try:
                for line in log_file.read_text(encoding="utf-8").splitlines()[-25:]:
                    line = line.strip()
                    if line:
                        logs.append(json.loads(line))
            except Exception:
                pass
        items.append({"id": p.name, "kind": kind, "path": str(p), "config": cfg_data, "logs": list(reversed(logs))})
    return items


def error_logs_endpoint(path: str, method: str, body: str | None) -> tuple[int, str, str]:
    """Handle /api/error-logs GET requests."""
    if method != "GET":
        return 405, json.dumps({"ok": False, "error": "Method Not Allowed"}), "application/json"

    parsed = urlparse(path)
    params = parse_qs(parsed.query)

    category = params.get("category", [None])[0]
    agent = params.get("agent", [None])[0]
    result = params.get("result", [None])[0]
    limit = int(params.get("limit", [50])[0])

    logs = _load_disk_error_logs(category)
    if category:
        logs.extend(ERROR_LOGS.get(category, []))
    else:
        for cat_logs in ERROR_LOGS.values():
            logs.extend(cat_logs)

    if agent:
        logs = [l for l in logs if l.get("agent") == agent]
    if result:
        logs = [l for l in logs if l.get("result") == result]
    if limit > 0:
        logs = logs[-limit:]

    return 200, json.dumps({"ok": True, "logs": logs, "category": category}, ensure_ascii=False), "application/json"


def training_data_endpoint(path: str, method: str, body: str | None) -> tuple[int, str, str]:
    """Handle /api/training-data GET requests."""
    if method != "GET":
        return 405, json.dumps({"ok": False, "error": "Method Not Allowed"}), "application/json"

    parsed = urlparse(path)
    params = parse_qs(parsed.query)
    category = params.get("category", [None])[0]

    all_entries = _load_disk_error_logs(None) + TRAINING_DATA.get("entries", [])
    cat_entries = [e for e in all_entries if e.get("category") == category] if category else all_entries

    result_counts: dict[str, int] = {}
    error_code_counts: dict[str, int] = {}
    model_usage: dict[str, int] = {}
    message_snippets: list[str] = []

    for e in cat_entries:
        r = e.get("result", "unknown")
        result_counts[r] = result_counts.get(r, 0) + 1
        ec = e.get("error_code")
        if ec:
            error_code_counts[ec] = error_code_counts.get(ec, 0) + 1
        mt = e.get("model_type", "unknown")
        model_usage[mt] = model_usage.get(mt, 0) + 1

    for e in cat_entries[:20]:
        snippet = e.get("message_snippet") or e.get("target", "")
        if snippet:
            message_snippets.append(snippet)

    training_summary = {
        "ok": True,
        "total_entries": len(all_entries),
        "category_entries": len(cat_entries),
        "result_counts": result_counts,
        "error_code_counts": error_code_counts,
        "model_usage": model_usage,
        "message_snippets": message_snippets[:10],
        "live_window": get_live_window_status(),
        "categories": ["writing", "analysis", "answers", "system"],
    }
    return 200, json.dumps(training_summary, ensure_ascii=False, indent=2), "application/json"


def live_window_status_endpoint(path: str, method: str, body: str | None) -> tuple[int, str, str]:
    """Handle /api/live-window-status GET/PUT requests."""
    global LIVE_WINDOW_STATUS

    if method == "GET":
        return 200, json.dumps({"ok": True, "status": LIVE_WINDOW_STATUS}, ensure_ascii=False), "application/json"

    if method == "PUT":
        parsed = urlparse(path)
        params = parse_qs(parsed.query)
        active = params.get("active", ["false"])[0].lower() == "true"
        minutes = int(params.get("minutes", ["0"])[0])
        if body:
            try:
                data = json.loads(body)
                if "active" in data:
                    active = bool(data["active"])
                if "minutes" in data:
                    minutes = int(data["minutes"])
            except Exception:
                pass
        LIVE_WINDOW_STATUS = {"active": active, "minutes_remaining": minutes}
        return 200, json.dumps({"ok": True, "status": LIVE_WINDOW_STATUS}, ensure_ascii=False), "application/json"

    return 405, json.dumps({"ok": False, "error": "Method Not Allowed"}), "application/json"


HTML_PAGE = "<!DOCTYPE html><html><body><h1>OpenClaw Mission Control — index.html missing</h1></body></html>"


class ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class PanelHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, format: str, *args) -> None:  # noqa: A002
        return

    def _send(self, code: int, body: str | bytes, content_type: str = "application/json") -> None:
        raw = body.encode("utf-8") if isinstance(body, str) else body
        self.send_response(code)
        self.send_header("Content-Type", f"{content_type}; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def _read_body(self) -> str:
        length = int(self.headers.get("Content-Length", "0") or "0")
        return self.rfile.read(length).decode("utf-8", errors="replace") if length > 0 else ""

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        route = parsed.path

        if route in ("/", "/index.html"):
            idx_path = pathlib.Path(__file__).resolve().parent / "index.html"
            html_out = idx_path.read_text(encoding="utf-8") if idx_path.exists() else HTML_PAGE
            self._send(200, html_out, "text/html")
            return

        if route == "/api/state":
            self._send(200, json.dumps(build_state(), ensure_ascii=False), "application/json")
            return

        if route == "/api/stream":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            try:
                while True:
                    payload = json.dumps(build_state(), ensure_ascii=False)
                    self.wfile.write(f"data: {payload}\n\n".encode("utf-8"))
                    self.wfile.flush()
                    time.sleep(2.0)
            except (BrokenPipeError, ConnectionResetError):
                return

        if route == "/api/qa-corrections":
            try:
                import meta_qa_auditor as qa_mod
                items = qa_mod.list_corrections(25)
                self._send(200, json.dumps({"ok": True, "items": items}, ensure_ascii=False), "application/json")
            except Exception as exc:
                self._send(500, json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), "application/json")
            return

        if route == "/api/error-logs":
            code, body, ctype = error_logs_endpoint(self.path, "GET", None)
            self._send(code, body, ctype)
            return

        if route == "/api/training-data":
            code, body, ctype = training_data_endpoint(self.path, "GET", None)
            self._send(code, body, ctype)
            return

        if route == "/api/live-window-status":
            code, body, ctype = live_window_status_endpoint(self.path, "GET", None)
            self._send(code, body, ctype)
            return

        if route == "/api/memory/agents":
            self._send(200, json.dumps({"ok": True, "items": _list_memory_folder("agents")}, ensure_ascii=False), "application/json")
            return

        if route == "/api/memory/sessions":
            self._send(200, json.dumps({"ok": True, "items": _list_memory_folder("sessions")}, ensure_ascii=False), "application/json")
            return

        if route == "/api/mcp-status":
            self._send(200, json.dumps(get_mcp_and_skills_status(), ensure_ascii=False), "application/json")
            return

        if route == "/api/services":
            self._send(200, json.dumps(get_services_status(), ensure_ascii=False), "application/json")
            return

        if route == "/api/bus/report":
            try:
                import agent_bus as bus
                params = parse_qs(parsed.query)
                hours = max(1, min(168, int(params.get("hours", ["24"])[0])))
                limit = max(1, min(200, int(params.get("limit", ["40"])[0])))
                self._send(200, json.dumps(bus.get_bus_report(hours=hours, limit=limit), ensure_ascii=False), "application/json")
            except Exception as exc:
                self._send(500, json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), "application/json")
            return

        if route == "/api/gerente-config":
            g_cfg = json.loads(GERENTE_CFG_PATH.read_text(encoding="utf-8")) if GERENTE_CFG_PATH.exists() else {}
            m_cfg = json.loads(CFG_PATH.read_text(encoding="utf-8")) if CFG_PATH.exists() else {}
            self._send(200, json.dumps({"ok": True, "gerente": g_cfg, "meta_business": m_cfg}, ensure_ascii=False), "application/json")
            return

        if route == "/api/full-logs":
            params = parse_qs(parsed.query)
            src = params.get("source", ["all"])[0]
            q = params.get("q", [""])[0]
            self._send(200, json.dumps({"ok": True, "logs": get_full_logs(src, q, 120)}, ensure_ascii=False), "application/json")
            return

        if route == "/api/autonomous-status":
            cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
            now = dt.datetime.now(LIMA_TZ)
            in_work, work_label = _compute_work_hours(cfg, now)
            auto_cfg = cfg.get("modo_autonomo", {})
            one_hour_ago = (now - dt.timedelta(hours=1)).isoformat(timespec="seconds")
            with hc.get_conn() as conn:
                used = conn.execute(
                    "SELECT COUNT(*) AS c FROM outbox WHERE channel IN ('meta_inbox', 'meta_comment') AND status='SENT' AND updated_at >= ?",
                    (one_hour_ago,),
                ).fetchone()["c"]
            resp = {
                "ok": True,
                "habilitado": bool(auto_cfg.get("habilitado", False)),
                "en_horario": in_work,
                "trabajo_label": work_label,
                "respuestas_hora": {
                    "usadas": used,
                    "maximas": int(auto_cfg.get("max_respuestas_por_hora", cfg.get("max_respuestas_por_hora", 20))),
                },
            }
            self._send(200, json.dumps(resp, ensure_ascii=False), "application/json")
            return

        if route == "/api/kb":
            params = parse_qs(parsed.query)
            q = params.get("q", [""])[0].strip()
            mode = params.get("mode", ["status"])[0].strip()
            cmd = [sys.executable, os.path.join(os.path.expanduser("~"), "Proyectos/openclaw-meta-posgrado/kb_query.py")]
            if mode == "programs":
                cmd += ["--programs", q or "all", "--limit", "15"]
            elif mode == "costs":
                cmd += ["--costs", q or "all", "--limit", "15"]
            elif mode == "search" and q:
                cmd += ["--search", q, "--limit", "10"]
            else:
                cmd += ["--status"]
            res = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
            out = res.stdout.strip() or json.dumps({"ok": False, "error": res.stderr[:180]})
            self._send(200 if res.returncode == 0 else 500, out, "application/json")
            return

        if route == "/api/comments":
            hc.init_db()
            cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
            ccfg = cfg.get("comentarios_config", {"modo": "goteo_gradual", "max_por_hora": 3})
            with hc.get_conn() as conn:
                posts = [dict(r) for r in conn.execute("SELECT * FROM fb_posts ORDER BY last_seen_at DESC LIMIT 20").fetchall()]
                comments = [dict(r) for r in conn.execute("SELECT c.*, p.post_title, p.post_topic, p.post_full_text FROM fb_comments c LEFT JOIN fb_posts p ON p.post_hash=c.post_hash ORDER BY c.created_at DESC LIMIT 60").fetchall()]
                models = [dict(r) for r in conn.execute("SELECT * FROM model_usage_stats ORDER BY calls_total DESC").fetchall()]
                hour_ago = (dt.datetime.now(LIMA_TZ) - dt.timedelta(hours=1)).isoformat(timespec="seconds")
                done_hour = conn.execute("SELECT COUNT(*) AS c FROM fb_comment_actions WHERE created_at >= ?", (hour_ago,)).fetchone()["c"]
            self._send(200, json.dumps({"ok": True, "config": ccfg, "done_hour": done_hour, "posts": posts, "comments": comments, "model_stats": models}, ensure_ascii=False), "application/json")
            return

        self._send(404, json.dumps({"ok": False, "error": "Not Found"}), "application/json")

    def do_PUT(self) -> None:
        parsed = urlparse(self.path)
        body = self._read_body()
        if parsed.path == "/api/live-window-status":
            code, resp, ctype = live_window_status_endpoint(self.path, "PUT", body)
            self._send(code, resp, ctype)
            return

        self._send(404, json.dumps({"ok": False, "error": "Not Found"}), "application/json")

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        route = parsed.path
        raw_body = self._read_body()
        try:
            data = json.loads(raw_body) if raw_body else {}
        except Exception:
            data = {}

        if route == "/api/services/control":
            svc = str(data.get("service", "")).strip()
            act = str(data.get("action", "")).strip()
            res = control_service(svc, act)
            self._send(200 if res.get("ok") else 400, json.dumps(res, ensure_ascii=False))
            return

        if route == "/api/gerente-config":
            GERENTE_CFG_PATH.parent.mkdir(parents=True, exist_ok=True)
            g_cfg = json.loads(GERENTE_CFG_PATH.read_text(encoding="utf-8")) if GERENTE_CFG_PATH.exists() else {}
            if "politica_costo" in data:
                g_cfg["politica_costo"] = str(data["politica_costo"])
            if "calidad_minima" in data:
                g_cfg["calidad_minima"] = str(data["calidad_minima"])
            if "rate_limit_horario" in data:
                g_cfg["rate_limit_horario"] = int(data["rate_limit_horario"])
            if "ventana_viva_segundos" in data:
                g_cfg["ventana_viva_segundos"] = int(data["ventana_viva_segundos"])
            if "whatsapp_oficial" in data and data["whatsapp_oficial"]:
                g_cfg["whatsapp_oficial"] = str(data["whatsapp_oficial"])
            if "requiere_humano_siempre_tipos" in data and isinstance(data["requiere_humano_siempre_tipos"], list):
                g_cfg.setdefault("politicas", {})["requiere_humano_siempre_tipos"] = data["requiere_humano_siempre_tipos"]
            GERENTE_CFG_PATH.write_text(json.dumps(g_cfg, indent=2, ensure_ascii=False), encoding="utf-8")

            m_cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
            if "whatsapp_oficial" in data and data["whatsapp_oficial"]:
                m_cfg["whatsapp_oficial"] = [str(data["whatsapp_oficial"])]
            if "rate_limit_horario" in data:
                m_cfg["max_respuestas_por_hora"] = int(data["rate_limit_horario"])
                m_cfg.setdefault("modo_autonomo", {})["max_respuestas_por_hora"] = int(data["rate_limit_horario"])
            CFG_PATH.write_text(json.dumps(m_cfg, indent=2, ensure_ascii=False), encoding="utf-8")
            hc.record_event("panel_control", "gerente_config_saved", "agents_config.json", "ok", {"politica": g_cfg.get("politica_costo")})
            self._send(200, json.dumps({"ok": True, "gerente": g_cfg}, ensure_ascii=False))
            return

        if route == "/api/qa-corrections":
            try:
                import meta_qa_auditor as qa_mod
                items = qa_mod.list_corrections(25)
                self._send(200, json.dumps({"ok": True, "items": items}, ensure_ascii=False), "application/json")
            except Exception as exc:
                self._send(500, json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), "application/json")
            return

        if route == "/api/qa-corrections/send":
            try:
                import meta_qa_auditor as qa_mod
                cid = int(data.get("id", 0))
                res = qa_mod.send_correction(cid)
                self._send(200 if res.get("ok") else 400, json.dumps(res, ensure_ascii=False))
            except Exception as exc:
                self._send(500, json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False))
            return

        if route == "/api/error-logs":
            cat = str(data.get("category", "system")).strip() or "system"
            if cat not in ("writing", "analysis", "answers", "system"):
                cat = "system"
            entry = {
                "timestamp": dt.datetime.now(LIMA_TZ).isoformat(timespec="seconds"),
                "agent": str(data.get("agent", "panel_qa")),
                "action": str(data.get("action", "qa_feedback")),
                "target": str(data.get("target", "General")),
                "result": str(data.get("result", "FAILED")),
                "category": cat,
                "error_code": str(data.get("error_code", "MANUAL_QA_CORRECTION")),
                "correction_suggestion": str(data.get("correction_suggestion", "")),
                "live_window": get_live_window_status().get("active", False),
            }
            cat_dir = ERRORS_LOG_DIR / cat
            cat_dir.mkdir(parents=True, exist_ok=True)
            with (cat_dir / "action_log.jsonl").open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
            add_error_log(entry)
            self._send(200, json.dumps({"ok": True, "entry": entry}, ensure_ascii=False))
            return

        if route == "/api/emergency-stop":
            cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
            cfg["modo"] = "pausado"
            cfg.setdefault("comentarios_config", {})["modo"] = "pausado"
            cfg.setdefault("modo_autonomo", {})["habilitado"] = False
            CFG_PATH.write_text(json.dumps(cfg, indent=2, ensure_ascii=False), encoding="utf-8")
            pathlib.Path("/tmp/openclaw_watcher.paused").write_text("paused_from_panel\n", encoding="utf-8")
            for pat in ("meta_browser_actor.py", "meta_control_supervisor.py", "meta_human_send.py", "meta_smart_responder.py", "meta_comment_worker.py", "meta_comments_scan.py", "meta_comment_send.py", "meta_instant_watcher.py"):
                for pid in _find_pids(pat):
                    try:
                        subprocess.run(["kill", str(pid)], timeout=2)
                    except Exception:
                        pass
            hc.record_event("panel_control", "emergency_stop", "all_agents", "ok", {"source": "kill_switch"})
            self._send(200, json.dumps({"ok": True, "modo": "pausado", "message": "Parada de emergencia ejecutada: todo pausado y envíos detenidos."}))
            return

        if route == "/api/mode":
            modo = str(data.get("modo", "")).strip()
            cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
            valid_modes = set(cfg.get("modos_disponibles", {}).keys()) or {
                "automatico_horario_laboral",
                "supervision_interactiva",
                "pasada_automatizada",
                "pausado",
            }
            if modo not in valid_modes:
                self._send(400, json.dumps({"ok": False, "error": "Modo inválido"}))
                return
            cfg["modo"] = modo
            CFG_PATH.write_text(json.dumps(cfg, indent=2, ensure_ascii=False), encoding="utf-8")
            self._send(200, json.dumps({"ok": True, "modo": modo}))
            return

        if route == "/api/comments/action":
            act = str(data.get("action", "")).strip().lower()
            if act == "set_mode":
                modo = str(data.get("modo", "automatico_horario_laboral")).strip().lower()
                valid_c = ("automatico_horario_laboral", "pasada_automatizada", "supervision_interactiva", "pausado", "goteo_gradual", "tiempo_real")
                if modo not in valid_c:
                    self._send(400, json.dumps({"ok": False, "error": "Modo inválido"}))
                    return
                cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
                cfg.setdefault("comentarios_config", {})["modo"] = modo
                if "max_por_hora" in data:
                    cfg["comentarios_config"]["max_por_hora"] = max(1, min(15, int(data["max_por_hora"])))
                CFG_PATH.write_text(json.dumps(cfg, indent=2, ensure_ascii=False), encoding="utf-8")
                self._send(200, json.dumps({"ok": True, "comentarios_config": cfg["comentarios_config"]}, ensure_ascii=False))
                return
            if act == "scan_comments":
                subprocess.Popen(
                    [sys.executable, str(HUB / "scripts" / "meta_comments_scan.py")],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    start_new_session=True,
                )
                hc.record_event("fb_comments", "manual_comments_scan", "facebook", "running", {"source": "panel"})
                self._send(200, json.dumps({"ok": True, "message": "Escaneo multi-publicación de comentarios iniciado"}, ensure_ascii=False))
                return
            if act == "drip_now":
                res = subprocess.run([sys.executable, str(HUB / "scripts" / "meta_comment_worker.py"), "--drip-step", "--force"], capture_output=True, text=True, timeout=90)
                out = json.loads(res.stdout) if res.stdout.strip().startswith("{") else {"ok": res.returncode == 0, "stdout": res.stdout[-200:], "stderr": res.stderr[-200:]}
                self._send(200 if out.get("ok") else 500, json.dumps(out, ensure_ascii=False))
                return
            if act in ("react", "reply", "skip"):
                ch = str(data.get("comment_hash", "")).strip()
                custom_reply = str(data.get("reply_text", "")).strip()
                cmd = [sys.executable, str(HUB / "scripts" / "meta_comment_worker.py"), "--action", act, "--comment-hash", ch]
                if custom_reply:
                    cmd += ["--custom-reply", custom_reply]
                res = subprocess.run(cmd, capture_output=True, text=True, timeout=90)
                out = json.loads(res.stdout) if res.stdout.strip().startswith("{") else {"ok": res.returncode == 0, "stdout": res.stdout[-200:], "stderr": res.stderr[-200:]}
                self._send(200 if out.get("ok") else 500, json.dumps(out, ensure_ascii=False))
                return
            self._send(400, json.dumps({"ok": False, "error": "Acción inválida"}))
            return

        if route == "/api/autonomous/toggle":
            accion = str(data.get("accion", "")).strip().lower()
            cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
            auto_cfg = cfg.setdefault("modo_autonomo", {})
            if accion == "activar":
                auto_cfg["habilitado"] = True
            elif accion == "desactivar":
                auto_cfg["habilitado"] = False
            else:
                auto_cfg["habilitado"] = not bool(auto_cfg.get("habilitado", False))
            CFG_PATH.write_text(json.dumps(cfg, indent=2, ensure_ascii=False), encoding="utf-8")
            estado = "activado" if auto_cfg["habilitado"] else "desactivado"
            self._send(200, json.dumps({"ok": True, "habilitado": auto_cfg["habilitado"], "message": f"Modo autónomo {estado}"}))
            return

        if route == "/api/orchestrate":
            job_id = hc.enqueue_job("meta_scan_orchestrate", target="inbox", payload={"source": "panel"}, priority=2)
            hc.record_event("secretario", "cycle_orchestrate_start", "inbox", "running", {"job_id": job_id, "source": "panel"})
            self._send(200, json.dumps({"ok": True, "job_id": job_id}))
            return

        if route == "/api/outbox/resolve":
            try:
                import meta_control_supervisor as sup
                act = str(data.get("action", "dismiss")).strip().lower()
                ikey = str(data.get("idempotency_key", "")).strip()
                out = sup.resolve_manual_review(action=act, idempotency_key=ikey)
                self._send(200 if out.get("ok") else 400, json.dumps(out, ensure_ascii=False), "application/json")
            except Exception as exc:
                self._send(500, json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), "application/json")
            return

        if route == "/api/reply":
            contact = str(data.get("contact", "")).strip()
            if not contact:
                self._send(400, json.dumps({"ok": False, "error": "Falta contact"}))
                return
            job_id = hc.enqueue_job("meta_reply", target=contact, payload={"contact": contact, "source": "panel"}, priority=1)
            hc.record_event("fb_inbox", "cycle_reply_start", contact, "running", {"job_id": job_id, "source": "panel"})
            self._send(200, json.dumps({"ok": True, "job_id": job_id, "contact": contact}))
            return

        self._send(404, json.dumps({"ok": False, "error": "Not Found"}), "application/json")


def main() -> None:
    hc.init_db()
    server = ThreadingHTTPServer(("127.0.0.1", PORT), PanelHandler)
    print(f"OpenClaw Mission Control escuchando en http://127.0.0.1:{PORT}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()

