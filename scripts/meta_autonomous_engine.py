#!/usr/bin/env python3
from __future__ import annotations
import pathlib
import os
import json, pathlib, sys, time
from datetime import datetime, timedelta
from typing import Any, Dict, Optional, Tuple
import hub_core as hc
HUB = pathlib.Path(os.environ.get("OPENCLAW_HUB_DIR", str(pathlib.Path(__file__).resolve().parent.parent)))
CFG_PATH = HUB / "config" / "meta_business.json"
MEM_PATH = HUB / "memorias" / "leads_memoria.json"
CATALOG_PATH = HUB / "config" / "catalogo_programas_web.json"
def now_lima(): return datetime.now(hc.LIMA_TZ)
def load_config(): return json.loads(CFG_PATH.read_text(encoding="utf-8")) if CFG_PATH.exists() else {}
def load_catalog(): return json.loads(CATALOG_PATH.read_text(encoding="utf-8")) if CATALOG_PATH.exists() else {}
def load_memoria(): 
    if MEM_PATH.exists():
        try: return json.loads(MEM_PATH.read_text(encoding="utf-8"))
        except Exception: return {"leads": []}
    return {"leads": []}
def evaluar_horario_fluida(cfg, ahora=None):
    ahora = ahora or now_lima(); hhmm = ahora.strftime("%H:%M")
    windows = cfg.get("horarios_atencion_fluida", [])
    for w in windows:
        inicio = w.get("inicio", "08:00"); fin = w.get("fin", "13:00")
        if inicio <= hhmm <= fin: return True, f"Turno {w.get('turno','laboral')} ({inicio}-{fin})", hhmm
    return False, f"Fuera de horario ({hhmm})", hhmm
def check_meta_rate_limit(contact_name, cfg):
    max_ph = int(cfg.get("max_respuestas_por_hora", 20))
    ccm = int(cfg.get("cooldown_contacto_min", 10))
    return hc.check_meta_rate_limit(contact_name, max_per_hour=max_ph, contact_cooldown_min=ccm)
def tiene_pendientes_para_responder(mem):
    for lead in mem.get("leads", []):
        p = str(lead.get("pendiente", "NO")).upper(); t = str(lead.get("tipo_contacto", "")).upper(); o = lead.get("omitido_manual", False)
        if p == "SI" and t in ("NUEVO","VOLVIO_A_ESCRIBIR") and not o: return True
    return False
def calcular_proximo_delay(cfg, mem, horario_dentro, ahora):
    max_ph = int(cfg.get("max_respuestas_por_hora", 20))
    try:
        with hc.get_conn() as conn:
            oh_ago = (now_lima() - timedelta(hours=1)).isoformat(timespec="seconds"); e = conn.execute("SELECT COUNT(*) AS c FROM outbox WHERE channel='meta_inbox' AND status='SENT' AND updated_at >= ?", (oh_ago,)).fetchone()["c"]
            if e >= max_ph: return 1800, "Rate limit forzoso"
    except Exception: pass
    if tiene_pendientes_para_responder(mem):
        for lead in mem.get("leads", []):
            t = str(lead.get("tipo_contacto", "")).upper(); p = str(lead.get("pendiente", "")).upper()
            if p == "SI" and t in ("NUEVO","VOLVIO_A_ESCRIBIR") and not lead.get("omitido_manual", False):
                return (45 if t=="NUEVO" else 180), f"Hay {t.lower()} en horario -> delay {('45s' if t=='NUEVO' else '3min')}"
    if not horario_dentro: return 600, "Fuera de horario -> 10min delay (solo TG)"
    return 300, "Sin leads pendientes -> reposo 5min"
def debe_escaneo_rapido(mem):
    for lead in mem.get("leads", []):
        if str(lead.get("tipo_contacto", "")).upper() == "NUEVO" and str(lead.get("pendiente", "")).upper() == "SI": return True
    return False
def evaluar_accion_autonoma(cfg, ahora=None):
    ahora = ahora or now_lima(); cfg = load_config() if not cfg else cfg; mem = load_memoria()
    horario_dentro, _, _ = evaluar_horario_fluida(cfg, ahora)
    if not horario_dentro:
        nn = [l for l in mem.get("leads", []) if str(l.get("tipo_contacto", "")).upper()=="NUEVO" and str(l.get("pendiente", "")).upper()=="SI" and not l.get("ultimo_mensaje_notificado", "")]
        if nn: return {"accion":"fuera_horario_solo_notificar","delay_segundos":30,"razon":f"{len(nn)} NUEVO sin notificar -> alerta TG rapid","notificar_tg":True,"horario_dentro":False}
        delay, razon = calcular_proximo_delay(cfg, mem, False, ahora); return {"accion":"fuera_horario_solo_notificar","delay_segundos":delay,"razon":razon,"notificar_tg":False,"horario_dentro":False}
    max_ph = int(cfg.get("max_respuestas_por_hora", 20))
    try:
        with hc.get_conn() as conn:
            oh_ago = (now_lima() - timedelta(hours=1)).isoformat(timespec="seconds"); e = conn.execute("SELECT COUNT(*) AS c FROM outbox WHERE channel='meta_inbox' AND status='SENT' AND updated_at >= ?", (oh_ago,)).fetchone()["c"]
            if e >= max_ph: return {"accion":"esperar_xs","delay_segundos":1800,"razon":f"Rate limit al maximo ({e}/{max_ph}) -> wait 3min forzoso","notificar_tg":False,"horario_dentro":True}
    except Exception: pass
    if tiene_pendientes_para_responder(mem):
        for lead in mem.get("leads", []):
            t = str(lead.get("tipo_contacto", "")).upper()
            if t == "NUEVO" and str(lead.get("pendiente", "")).upper() == "SI":
                return {"accion":"responder_now","delay_segundos":0,"razon":f"NUEVO detectado: {lead.get('nombre','Sin nombre')} -> responder inmediatamente","notificar_tg":True,"horario_dentro":True,"contacto_destino":lead.get("nombre","")}
        for lead in mem.get("leads", []):
            t = str(lead.get("tipo_contacto", "")).upper()
            if t == "VOLVIO_A_ESCRIBIR" and str(lead.get("pendiente", "")).upper() == "SI":
                return {"accion":"responder_now","delay_segundos":0,"razon":f"VOLVIO_A_ESCRIBIR detectado: {lead.get('nombre','Sin nombre')} -> responder en este ciclo","notificar_tg":True,"horario_dentro":True,"contacto_destino":lead.get("nombre","")}
    delay, razon = calcular_proximo_delay(cfg, mem, True, ahora)
    return {"accion":"escaneo_now","delay_segundos":delay,"razon":razon,"notificar_tg":debe_escaneo_rapido(mem),"horario_dentro":True}
def main():
    import argparse
    parser = argparse.ArgumentParser(description="Motor Autonomo OpenClaw")
    parser.add_argument("--once", action="store_true", help="Ejecutar una sola evaluacion y salir")
    parser.add_argument("--loop", action="store_true", help="Bucle continuo durante horario laboral")
    parser.add_argument("--timeout", type=int, default=60, help="Timeout maximo entre iteraciones en modo loop (segundos)")
    args = parser.parse_args()
    cfg = load_config(); ahora = now_lima(); resultado = evaluar_accion_autonoma(cfg, ahora)
    output = {"ts":ahora.strftime("%Y-%m-%d %H:%M:%S"), "accion":resultado["accion"], "delay_segundos":resultado["delay_segundos"], "razon":resultado["razon"], "notificar_tg":resultado["notificar_tg"], "horario_dentro":resultado["horario_dentro"]}
    print(json.dumps(output, ensure_ascii=False, indent=2))
    if args.loop:
        delay = resultado["delay_segundos"]
        print(f"[Autonomo] Esperando {delay}s antes de siguiente evaluacion...", flush=True)
        time.sleep(delay)
        if args.loop: main()
    return 0
if __name__ == "__main__": sys.exit(main())
