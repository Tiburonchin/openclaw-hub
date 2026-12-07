#!/usr/bin/env python3
"""Orquestador Fan-Out / Fan-In con Sesiones Efímeras y Blackboard SQLite WAL — OpenClaw Hub.

Implementa el patrón industrial 'Orchestrator-Workers + Shared Blackboard':
1. Crea un `trace_id` único para toda la ejecución.
2. FAN-OUT (Paralelo, max_workers=3, <50 ms en Capa 0 sin colisionar Chromium):
   - Worker `fb_inbox_analyzer`: analiza todos los pendientes (FB + IG) y prepara respuestas fluidas con derivación web.
   - Worker `system_health`: audita RAM, disco, Gateway (18789), Watcher y Mission Control (18795).
   - Worker `metrics_auditor`: consolida métricas de SQLite WAL (Outbox, Rate Limit, FAQ Cache, cola FIFO).
3. FAN-IN (Reunión en Blackboard `openclaw_hub.db`):
   - Registra cada sub-tarea con el mismo `trace_id` (visible en tiempo real en http://127.0.0.1:18795/).
   - Devuelve un payload JSON ultra-compacto (~300 tokens) para `secretario`.
4. SESIÓN EFÍMERA OPCIONAL (`--brief-telegram`):
   - Invoca a `secretario` en una sesión NUEVA efímera (`--session-id orch-<trace_id>`) para evitar
     arrastrar historiales pesados (0 context rot) y entrega el reporte ejecutivo a Telegram.
5. ENCOLADO SEGURO (`--enqueue-pending`):
   - Encola los pendientes válidos en `browser_queue` (FIFO con `flock`) para que el navegador
     envíe uno por uno sin colisiones ni duplicados.
"""

from __future__ import annotations
import os

import argparse
import concurrent.futures
import datetime as dt
import json
import pathlib
import shutil
import socket
import subprocess
import sys
import time

SCRIPTS_DIR = pathlib.Path(__file__).resolve().parent.parent / "scripts"
sys.path.insert(0, str(SCRIPTS_DIR))
import hub_core as hc  # noqa: E402
import meta_smart_responder as msr  # noqa: E402

OPENCLAW_BIN = os.path.join(os.path.expanduser("~"), ".local/bin/openclaw")
LIMA_TZ = dt.timezone(dt.timedelta(hours=-5))


def port_alive(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.6):
            return True
    except OSError:
        return False


def worker_inbox_analyzer(trace_id: str) -> dict:
    t0 = time.perf_counter()
    catalog = msr.load_catalog()
    with hc.get_conn() as conn:
        rows = [
            dict(r)
            for r in conn.execute(
                "SELECT nombre, canal, ref_actual, tipo_contacto, pendiente, programa_interes, ultimo_mensaje, fecha_hilo "
                "FROM leads WHERE pendiente LIKE 'SI%' ORDER BY ultima_actualizacion DESC"
            ).fetchall()
        ]
    analyzed = []
    for r in rows:
        det = msr.detect_program_and_intent(r["ultimo_mensaje"], catalog)
        if det["categoria"] == "SPAM_PHISHING":
            continue
        analyzed.append(
            {
                "nombre": r["nombre"],
                "canal": r["canal"],
                "tipo": r["tipo_contacto"],
                "programa": det["programa_detectado"][:95],
                "url": det["url_derivacion"],
                "msg": r["ultimo_mensaje"][:100],
            }
        )
    ms = round((time.perf_counter() - t0) * 1000, 1)
    hc.record_event("worker_inbox", "fan_out_done", trace_id, "ok", {"pendientes": len(analyzed), "ms": ms})
    return {"worker": "fb_inbox_analyzer", "ms": ms, "pendientes": len(analyzed), "items": analyzed}


def worker_system_health(trace_id: str) -> dict:
    t0 = time.perf_counter()
    du = shutil.disk_usage(os.path.expanduser("~"))
    disk_pct = round((du.used / du.total) * 100, 1)
    mem_free_gb = 0.0
    try:
        for line in pathlib.Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemAvailable:"):
                mem_free_gb = round(int(line.split()[1]) / (1024 * 1024), 1)
                break
    except Exception:
        pass
    data = {
        "worker": "system_health",
        "gateway_18789": port_alive(18789),
        "panel_18795": port_alive(18795),
        "ram_disponible_gb": mem_free_gb,
        "disco_usado_pct": disk_pct,
        "ms": round((time.perf_counter() - t0) * 1000, 1),
    }
    hc.record_event("worker_health", "fan_out_done", trace_id, "ok", data)
    return data


def worker_metrics_auditor(trace_id: str) -> dict:
    t0 = time.perf_counter()
    rep = hc.cqrs_fast_report()
    rl_ok, rl_msg = hc.check_meta_rate_limit("__audit__", max_per_hour=20)
    data = {
        "worker": "metrics_auditor",
        "total_leads": rep["total_leads"],
        "outbox": rep["outbox"],
        "faq_cache": rep["faq_cache"],
        "rate_limit": rl_msg,
        "rate_ok": rl_ok,
        "ms": round((time.perf_counter() - t0) * 1000, 1),
    }
    hc.record_event("worker_metrics", "fan_out_done", trace_id, "ok", {"total_leads": rep["total_leads"], "ms": data["ms"]})
    return data


def main() -> int:
    parser = argparse.ArgumentParser(description="Orquestador Fan-Out / Fan-In con Sesiones Efímeras (OpenClaw)")
    parser.add_argument("--autonomous", action="store_true", help="Modo autónomo continuo durante horario laboral, evalúa cada iteración si responder o esperar")
    parser.add_argument("--autonomous-timeout", type=int, default=60, help="Timeout máximo entre iteraciones en modo loop (segundos)")
    parser.add_argument("--enqueue-pending", action="store_true", help="Encola todos los pendientes válidos en browser_queue (FIFO)")
    parser.add_argument("--brief-telegram", action="store_true", help="Reúne los resultados en una sesión efímera nueva de secretario y los envía a Telegram")
    args = parser.parse_args()
    if args.autonomous:
        print("[Autonomo] Iniciando modo autónomo continuo...", flush=True)
        hc.init_db()
        # Verificar que estamos en horario
        cfg = json.loads(open(os.path.join(os.path.expanduser("~"), "Proyectos/openclaw-hub/config/meta_business.json")).read())
        ahora = __import__('datetime').datetime.now(__import__('datetime').timezone(__import__('datetime').timedelta(hours=-5)))
        from meta_autonomous_engine import evaluar_horario_fluida
        horario_dentro, _, _ = evaluar_horario_fluida(cfg, ahora)
        if not horario_dentro:
            print("[Autonomo] Fuera de horario laboral. Solo notificaciones Telegram.", flush=True)
        else:
            print(f"[Autonomo] En horario laboral. Iteraciones cada {args.autonomous_timeout}s.", flush=True)

    hc.init_db()
    t_start = time.perf_counter()
    trace_id = f"orch_{dt.datetime.now(LIMA_TZ).strftime('%Y%m%d_%H%M%S')}"
    hc.record_event("orchestrator", "fan_out_start", trace_id, "running", {"workers": 3})

    # FAN-OUT: 3 workers en paralelo (0 tokens LLM, sin tocar Chromium)
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        f_inbox = pool.submit(worker_inbox_analyzer, trace_id)
        f_health = pool.submit(worker_system_health, trace_id)
        f_metrics = pool.submit(worker_metrics_auditor, trace_id)
        r_inbox = f_inbox.result()
        r_health = f_health.result()
        r_metrics = f_metrics.result()

    enqueued_ids = []
    if args.enqueue_pending:
        cfg_orch = json.loads(open(os.path.join(os.path.expanduser("~"), "Proyectos/openclaw-hub/config/meta_business.json")).read())
        if cfg_orch.get("arquitectura_v4", True):
            catalog = msr.load_catalog()
            with hc.get_conn() as conn:
                lead_rows = [
                    dict(r)
                    for r in conn.execute(
                        "SELECT * FROM leads WHERE pendiente LIKE 'SI%' AND COALESCE(requiere_asistencia_especializada,'NO') != 'SI' ORDER BY ultima_actualizacion DESC"
                    ).fetchall()
                ]
            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as dpool:
                futs = [dpool.submit(msr.draft_lead_to_outbox, ld, catalog) for ld in lead_rows]
                for f in concurrent.futures.as_completed(futs):
                    try:
                        dres = f.result()
                        if dres.get("drafted"):
                            enqueued_ids.append({"contact": dres["contact"], "idempotency_key": dres["idempotency_key"], "mode": "v4_outbox_drafted"})
                    except Exception:
                        pass
        else:
            for item in r_inbox["items"]:
                res = subprocess.run(
                    [sys.executable, str(SCRIPTS_DIR / "meta_smart_responder.py"), "--contact", item["nombre"], "--style", "random", "--enqueue"],
                    capture_output=True, text=True, timeout=20,
                )
                if res.returncode == 0 and res.stdout.strip().startswith("{"):
                    jid = json.loads(res.stdout).get("enqueued_job_id")
                    if jid:
                        enqueued_ids.append({"contact": item["nombre"], "job_id": jid})

    total_ms = round((time.perf_counter() - t_start) * 1000, 1)
    fan_in = {
        "ok": True,
        "trace_id": trace_id,
        "total_fan_out_fan_in_ms": total_ms,
        "inbox": r_inbox,
        "system": r_health,
        "metrics": r_metrics,
        "enqueued_fifo": enqueued_ids,
    }
    hc.record_event("orchestrator", "fan_in_complete", trace_id, "ok", {"total_ms": total_ms, "pendientes": r_inbox["pendientes"]})

    # SESIÓN EFÍMERA NUEVA EN SECRETARIO (0 context rot, ~300 tokens de entrada)
    if args.brief_telegram:
        compact_prompt = (
            f"Resume en español de forma breve y clara para Telegram este Fan-In del orquestador (trace {trace_id}, "
            f"ejecutado en {total_ms} ms): " + json.dumps(fan_in, ensure_ascii=False)
        )
        res = subprocess.run(
            [
                OPENCLAW_BIN, "agent", "--agent", "secretario",
                "--session-id", trace_id,
                "--deliver", "--reply-channel", "telegram", "--reply-to", "YOUR_TELEGRAM_CHAT_ID",
                "--message", compact_prompt, "--timeout", "60",
            ],
            capture_output=True, text=True, timeout=75,
        )
        fan_in["ephemeral_session_sent"] = res.returncode == 0

    print(json.dumps(fan_in, ensure_ascii=False, indent=2))
    # Bucle autónomo si fue activado
    if args.autonomous:
        import json as _json
        from meta_autonomous_engine import evaluar_accion_autonoma
        import subprocess
        max_iterations = 360
        iteration = 0
        while iteration < max_iterations:
            iteration += 1
            eval_result = evaluar_accion_autonoma(cfg, ahora)
            print(f"[Autonomo] Iteracion {iteration}: {eval_result['accion']} - {eval_result['razon']}", flush=True)
            if eval_result['accion'] == 'responder_now':
                contacto = eval_result.get('contacto_destino', 'Desconocido')
                print(f"[Autonomo] Respondiendo a {contacto}...", flush=True)
                resp = subprocess.run(
                    [sys.executable, str(SCRIPTS_DIR / 'meta_smart_responder.py'),
                     '--contact', contacto, '--style', 'random', '--send'],
                    capture_output=True, text=True, timeout=120
                )
                print(f"[Autonomo] Resultado envio: {resp.stdout[-200:] if resp.stdout else ''}", flush=True)
            elif eval_result['accion'] == 'esperar_xs':
                print(f"[Autonomo] Esperando delay forzoso de {eval_result['delay_segundos']}s...", flush=True)
                time.sleep(eval_result['delay_segundos'])
            elif eval_result['accion'] == 'escaneo_now':
                print(f"[Autonomo] Ejecutando escaneo...", flush=True)
                subprocess.run([sys.executable, str(SCRIPTS_DIR / 'meta_inbox_scan.py'), '--skip-comments'], capture_output=True, text=True, timeout=60)
            elif eval_result['accion'] == 'fuera_horario_solo_notificar':
                print(f"[Autonomo] Fuera de horario, solo notificacion Telegram.", flush=True)
                break
            time.sleep(args.autonomous_timeout)
            cfg = json.loads(open(os.path.join(os.path.expanduser('~'), 'Proyectos/openclaw-hub/config/meta_business.json')).read())
            ahora = __import__('datetime').datetime.now(__import__('datetime').timezone(__import__('datetime').timedelta(hours=-5)))
        print(f"[Autonomo] Bucle completado ({iteration} iteraciones).", flush=True)

    return 0


if __name__ == "__main__":
    sys.exit(main())
