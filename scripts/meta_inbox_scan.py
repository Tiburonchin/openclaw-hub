#!/usr/bin/env python3
"""Escáner determinístico de 0 tokens para Meta Business Suite (Bandeja + Comentarios FB).

Funciones principales:
1. Escanea `Todos los mensajes` (Messenger + Instagram) soportando refs con prefijo de frame (`f2e...`, `e...`),
   hilos seleccionados, avatares intermedios y etiquetas `ad_id`.
2. Escanea `Comentarios de Facebook`, extrayendo tanto las publicaciones con comentarios recientes como los
   comentarios individuales visibles con sus botones de acción (`Me gusta`, `Reaccionar`, `Responder`, `Enviar mensaje`).
3. Compara cada contacto contra `leads_memoria.json` para detectar con precisión:
   - `NUEVO` (primera vez que escribe)
   - `VOLVIO_A_ESCRIBIR` (contacto recurrente o existente con un mensaje nuevo sin responder)
   - `PENDIENTE_RESPUESTA` vs `RESPONDIDO`
4. Actualiza `leads_memoria.json` y `leads_meta_business.txt` sin ninguna restricción piloto.
5. Si se invoca con `--notify-telegram`, envía una alerta inmediata por Telegram cuando detecta
   personas nuevas o que volvieron a escribir, ofreciendo las modalidades:
   - Responder ahora
   - Esperar al ciclo de 25-30 min (horarios 08:00-13:00 y 15:00-17:00)
   - Ejecutar pasada automatizada
   - Elegir manualmente a quién responder y a quién omitir.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import pathlib
import re
import subprocess
import sys
import time
import urllib.parse
import urllib.request

from hub_core import (
    browser_lock,
    init_db,
    make_idempotency_key,
    outbox_begin,
    outbox_mark,
    record_event,
    upsert_leads_batch,
)

HUB = pathlib.Path(os.environ.get("OPENCLAW_HUB_DIR", str(pathlib.Path(__file__).resolve().parent.parent)))
CFG_PATH = HUB / "config" / "meta_business.json"
ENV_PATH = pathlib.Path(os.environ.get("OPENCLAW_ENV_PATH", str(pathlib.Path.home() / ".config/openclaw/.env")))
OPENCLAW_BIN = os.path.join(os.path.expanduser("~"), ".local/bin/openclaw")
LIMA_TZ = dt.timezone(dt.timedelta(hours=-5))

# 8-minute live window state: after new message, keep agent alert for rapid response
LIVE_WINDOW_ACTIVE = False
LIVE_WINDOW_TS = None
LIVE_WINDOW_DURATION = 480  # 8 minutes in seconds


def now_lima() -> dt.datetime:
    return dt.datetime.now(LIMA_TZ)


def reset_live_window() -> None:
    """Reset the live window state after 8 minutes elapsed."""
    global LIVE_WINDOW_ACTIVE, LIVE_WINDOW_TS
    LIVE_WINDOW_ACTIVE = False
    LIVE_WINDOW_TS = None


def check_live_window(current: dt.datetime | None = None) -> bool:
    """Check if live window is active and expire if 8 minutes elapsed.

    Returns True if live window is still active, False if expired.
    """
    global LIVE_WINDOW_ACTIVE, LIVE_WINDOW_TS
    current = current or now_lima()
    if LIVE_WINDOW_ACTIVE and LIVE_WINDOW_TS is not None:
        elapsed = (current - LIVE_WINDOW_TS).total_seconds()
        if elapsed > LIVE_WINDOW_DURATION:
            reset_live_window()
            return False
    return LIVE_WINDOW_ACTIVE


def classify_message_type(message: str) -> str:
    """Classify message into: writing, analysis, or answers category.

    - WRITING: Needs text composition (program info, costs, requirements inquiries)
    - ANALYSIS: Needs KB lookup, program comparison, derivation
    - ANSWERS: Direct QA from knowledge base, simple greetings/info requests
    """
    low = (message or "").lower().strip()

    if not low:
        return "answers"

    # Writing category: inquiries about programs, costs, requirements
    writing_keywords = [
        "maestría", "maestría en", "doctorado", "especialidad",
        "costo", "precio", "inscripción", "admisión",
        "requisitos", "plan de estudios", "materias",
        "becas", "descuentos", "tasa",
    ]
    if any(kw in low for kw in writing_keywords):
        return "writing"

    # Analysis category: complex questions, comparisons, derivations
    analysis_keywords = [
        "comparar", "diferencia", "cuál es mejor",
        "qué programa", "cuáles programas",
        "información sobre", "datos de",
        "plan de estudios", "temario",
        "asesoría", "orientación",
    ]
    if any(kw in low for kw in analysis_keywords):
        return "analysis"

    # Answers category: greetings, simple info, direct questions
    answers_keywords = [
        "hola", "hol", "buen día", "buenos días",
        "gracias", "gracias por",
        "quiero información", "quisiera saber",
        "enviar", "whatsapp", "contacto",
    ]
    if any(kw in low for kw in answers_keywords):
        return "answers"

    # Default: if message has substantial content, it's writing; otherwise answers
    if len(low) > 12:
        return "writing"
    return "answers"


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


def in_attention_schedule(cfg: dict, current: dt.datetime | None = None) -> tuple[bool, str]:
    current = current or now_lima()
    hhmm = current.strftime("%H:%M")
    windows = cfg.get("horarios_atencion_fluida", [])
    for w in windows:
        start = w.get("inicio", "08:00")
        end = w.get("fin", "13:00")
        if start <= hhmm <= end:
            return True, f"EN HORARIO FLUIDO ({w.get('turno', 'activo')}: {start}-{end})"
    win_str = ", ".join(f"{w.get('inicio')}-{w.get('fin')}" for w in windows) or "08:00-13:00, 15:00-17:00"
    return False, f"FUERA DE HORARIO FLUIDO (actual {hhmm}; horarios: {win_str})"


def run_browser(profile: str, *args: str, timeout: int = 50) -> str:
    cmd = [OPENCLAW_BIN, "browser", "--browser-profile", profile, *args]
    is_snapshot = bool(args and args[0] == "snapshot")
    max_attempts = 3 if is_snapshot else 2
    last_err = ""
    for attempt in range(max_attempts):
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        if res.returncode == 0:
            return res.stdout
        err = res.stderr.strip() or res.stdout.strip()
        last_err = err
        if "beforeunload" in err or "pending dialog blocks" in err:
            subprocess.run(
                [OPENCLAW_BIN, "browser", "--browser-profile", profile, "dialog", "--accept"],
                capture_output=True,
                text=True,
                timeout=15,
            )
            time.sleep(0.6)
            continue
        if attempt + 1 < max_attempts and any(
            k in err for k in ("ariaSnapshot", "TimeoutError", "Timeout", "GatewayClientRequestError", "Execution context was destroyed")
        ):
            time.sleep(1.5 * (attempt + 1))
            continue
        break
    raise RuntimeError(last_err)


def infer_program(text: str) -> str:
    low = text.lower()
    low_prog = re.sub(r"\b(en\s+f[ií]sic[oa]|t[ií]tulo\s+f[ií]sic[oa]|diploma\s+f[ií]sic[oa]|copia\s+f[ií]sic[oa])\b", " ", low)
    if re.search(r"\b(egresad[oa]s?|obtener\s+mi\s+t[ií]tulo|grados\s+y\s+t[ií]tulos|diploma\s+f[ií]sic[oa])\b", low):
        if "emergencia" in low or "desastres" in low:
            return "Trámite de Título (Egresado) — Especialidad en Emergencias y Desastres (FCS)"
        return "Trámite de Título / Diploma (Egresado — Grados y Títulos UNAC)"
    if any(k in low_prog for k in ("emergencia", "desastres", "salud", "enfermer")):
        return "Maestrías, Doctorados y 16 Especialidades en Ciencias de la Salud (FCS)"
    if any(k in low_prog for k in ("didactica", "didáctica", "matematica", "matemática", "matemáica", "fisica y matematica", "física y matemática")):
        return "Maestría en Didáctica de la Enseñanza de la Física y Matemática (FCNM)"
    if any(k in low for k in ("politica y gestion", "política y gestión", "gestion en salud", "gestión en salud")):
        return "Especialidad en Política y Gestión de la Salud en Enfermería (FCS)"
    if any(k in low for k in ("recursos humanos", "talento humano", "desarrollo humano", "capital humano")):
        return "Maestría en Gerencia de Calidad y Desarrollo Humano (FIQ) / Administración Estratégica (FCA)"
    if "sistemas" in low or "ciberseguridad" in low or "software" in low or "inteligencia artificial" in low:
        return "Maestrías en Ing. de Sistemas / Ciberseguridad / IA y Ciencia de Datos (FIIS)"
    if "salud" in low or "enfermer" in low:
        return "Maestrías, Doctorados y 16 Especialidades en Ciencias de la Salud (FCS)"
    if "doctorado" in low:
        return "12 Programas de Doctorado Posgrado UNAC 2026B"
    if "especialidad" in low or "segunda especialidad" in low:
        return "17 Segundas Especialidades Profesionales UNAC 2026B"
    if "maestr" in low:
        return "39 Maestrías Posgrado UNAC 2026B (12 Facultades)"
    if "costo" in low or "precio" in low or "inscripci" in low or "admisi" in low:
        return "Admisión y Costos Posgrado UNAC 2026B (S/. 200 Maestría | S/. 250 Doctorado | S/. 120 Especialidad)"
    return "Catálogo General (68 Programas en https://posgradounac.edu.pe/programas/programas.php)"


def check_human_escalation(text: str) -> tuple[str, str]:
    low = text.lower()
    keywords = {
        "convalid": "Solicitud de convalidación o traslado",
        "traslad": "Solicitud de traslado académico",
        "reclam": "Reclamo o queja de usuario",
        "devoluci": "Consulta sobre devolución de pago",
        "boleta": "Verificación de boleta/voucher personal",
        "voucher": "Verificación de voucher de pago personal",
        "beca": "Consulta de beca o descuento especial",
    }
    for kw, reason in keywords.items():
        if kw in low:
            return "SI", reason
    return "NO", "-"


def parse_badges(snap: str) -> dict[str, str]:
    def badge(label: str) -> str:
        m = re.search(
            rf'link "{re.escape(label)}"[^\n]*\n(?:.*?\n){{1,7}}?\s*- generic \[ref=[a-z0-9]+\]: "?([^"\n]+)"?\n\s*- status \[ref=[a-z0-9]+\]: ([^\n]+)',
            snap,
        )
        if m:
            return f"{m.group(1).strip()} ({m.group(2).strip()})"
        m2 = re.search(rf'link "{re.escape(label)}".*?status \[ref=[a-z0-9]+\]: ([^\n]+)', snap, re.S)
        return m2.group(1).strip() if m2 else "0"

    return {
        "todos_los_mensajes": badge("Todos los mensajes"),
        "messenger": badge("Messenger"),
        "comentarios_fb": badge("Comentarios de Facebook"),
    }


def parse_inbox_threads(snap: str) -> list[dict]:
    """Extrae todos los hilos visibles en Todos los mensajes, soportando refs f2e..., e...,
    avatares intermedios, hilos seleccionados y etiquetas ad_id.
    """
    lines = snap.splitlines()
    threads: list[dict] = []
    seen: set[str] = set()

    img_re = re.compile(r'^\s*- img "(Messenger|Instagram)" \[ref=([a-z0-9]+)\]')
    gen_text_re = re.compile(r'^\s*- generic \[ref=([a-z0-9]+)\]: ([^\n]+)$')
    pointer_re = re.compile(r'^\s*- generic \[ref=([a-z0-9]+)\] \[cursor=pointer\]:')
    time_re = re.compile(r'^\s*- text: ([^\n]+)$')

    for idx, line in enumerate(lines):
        m_img = img_re.match(line)
        if not m_img:
            continue
        channel, img_ref = m_img.group(1), m_img.group(2)

        # Look backwards up to 8 lines for a [cursor=pointer] container ref
        row_ref = img_ref
        for back in range(max(0, idx - 8), idx):
            mp = pointer_re.match(lines[back])
            if mp:
                row_ref = mp.group(1)

        # Look forward up to 18 lines for Name, Preview, and Timestamp
        gen_items: list[tuple[str, str]] = []
        thread_time = ""
        for fwd in range(idx + 1, min(len(lines), idx + 22)):
            if img_re.match(lines[fwd]):
                break
            mg = gen_text_re.match(lines[fwd])
            if mg:
                gref, gval = mg.group(1), mg.group(2).strip().strip('"')
                gval = re.sub(r"\s*\[new\]$", "", gval).strip()
                if not gval or gval == "[new]" or gval.startswith("ad_id") or gval in ("Mover a listo", "Marcar para seguimiento"):
                    continue
                gen_items.append((gref, gval))
            mt = time_re.match(lines[fwd])
            if mt and not thread_time:
                thread_time = mt.group(1).strip()

        if len(gen_items) < 2:
            continue

        name_ref, name = gen_items[0]
        _, preview = gen_items[1]
        if name in seen or len(name) > 80 or name in ("Todos los mensajes", "Messenger", "Instagram"):
            continue
        seen.add(name)

        from_page = preview.startswith("Tú:")
        threads.append(
            {
                "ref": name_ref,
                "row_ref": row_ref,
                "canal": channel,
                "nombre": name,
                "ultimo_mensaje": preview[:220],
                "fecha_hilo": thread_time or "-",
                "respondido_por_pagina": from_page,
                "pendiente_respuesta": not from_page,
            }
        )

    return threads


def parse_fb_comments(snap: str) -> dict:
    """Extrae tanto la lista de publicaciones con comentarios en el panel izquierdo
    como los comentarios individuales visibles en el panel derecho con sus refs de acción.
    """
    lines = snap.splitlines()
    posts: list[dict] = []
    img_fb_re = re.compile(r'^\s*- img "Facebook" \[ref=([a-z0-9]+)\]')
    gen_text_re = re.compile(r'^\s*- generic \[ref=([a-z0-9]+)\]: ([^\n]+)$')
    time_re = re.compile(r'^\s*- text: ([^\n]+)$')

    for idx, line in enumerate(lines):
        m_img = img_fb_re.match(line)
        if not m_img:
            continue
        gen_items: list[tuple[str, str]] = []
        post_time = ""
        has_grid = False
        for fwd in range(idx + 1, min(len(lines), idx + 22)):
            if img_fb_re.match(lines[fwd]):
                break
            if "gridcell" in lines[fwd]:
                has_grid = True
            mg = gen_text_re.match(lines[fwd])
            if mg:
                gref, gval = mg.group(1), mg.group(2).strip().strip('"')
                gen_items.append((gref, gval))
            mt = time_re.match(lines[fwd])
            if mt and not post_time:
                post_time = mt.group(1).strip()
        if has_grid and len(gen_items) >= 2:
            title_ref, title = gen_items[0]
            _, summary = gen_items[1]
            if "Aún no hay comentarios" in summary:
                continue
            posts.append(
                {
                    "post_ref": title_ref,
                    "publicacion": title[:110],
                    "resumen_comentarios": summary[:160],
                    "fecha": post_time or "-",
                }
            )

    # Extract individual comments in the active post right pane
    comments: list[dict] = []
    art_re = re.compile(r'^\s*- article "Comentario de ([^"]+)" \[ref=([a-z0-9]+)\]:')
    btn_re = re.compile(r'^\s*- button "([^"]+)" \[ref=([a-z0-9]+)\]')
    txt_re = re.compile(r'^\s*- text: ([^\n]+)$')

    for idx, line in enumerate(lines):
        ma = art_re.match(line)
        if not ma:
            continue
        raw_header, art_ref = ma.group(1).strip(), ma.group(2)
        # e.g. "Luz Flores hace 3 días"
        m_author = re.match(r"^(.*?)\s+hace\s+(.+)$", raw_header)
        author = m_author.group(1).strip() if m_author else raw_header
        ago = f"hace {m_author.group(2).strip()}" if m_author else "-"

        comment_text = ""
        like_ref = ""
        react_ref = ""
        reply_ref = ""
        dm_ref = ""

        for fwd in range(idx + 1, min(len(lines), idx + 55)):
            if art_re.match(lines[fwd]):
                break
            mt = txt_re.match(lines[fwd])
            if mt and not comment_text:
                candidate = mt.group(1).strip()
                if candidate and candidate not in ("·", "Fan destacado", "Autor"):
                    comment_text = candidate
            mb = btn_re.match(lines[fwd])
            if mb:
                bname, bref = mb.group(1), mb.group(2)
                if bname == "Me gusta" and not like_ref:
                    like_ref = bref
                elif bname == "Reaccionar" and not react_ref:
                    react_ref = bref
                elif bname == "Responder" and not reply_ref:
                    reply_ref = bref
                elif bname == "Enviar mensaje" and not dm_ref:
                    dm_ref = bref

        comments.append(
            {
                "article_ref": art_ref,
                "autor": author,
                "hace": ago,
                "texto": comment_text or "(Sticker / GIF / reacción visual)",
                "like_ref": like_ref,
                "react_ref": react_ref,
                "reply_ref": reply_ref,
                "dm_ref": dm_ref,
            }
        )

    return {
        "publicaciones_con_comentarios": posts[:10],
        "comentarios_post_activo": comments[:15],
    }


def sync_memory_and_detect(
    cfg: dict,
    threads: list[dict],
    comments_data: dict,
    ts_iso: str,
    skip_comments: bool = False,
) -> tuple[dict, list[dict], list[dict]]:
    mem_path = pathlib.Path(cfg["archivo_memoria_json"])
    txt_path = pathlib.Path(cfg["archivo_leads_txt"])
    omit_list = [x.strip().lower() for x in cfg.get("omitir_contactos", []) if x.strip()]

    if mem_path.exists():
        try:
            mem = json.loads(mem_path.read_text(encoding="utf-8"))
        except Exception:
            mem = {"leads": [], "comentarios": []}
    else:
        mem = {"leads": [], "comentarios": []}

    existing_by_name: dict[str, dict] = {}
    for item in mem.get("leads", []):
        if isinstance(item, dict) and item.get("nombre"):
            clean_name = item["nombre"].replace(" (Edgar Ramos - PILOTO)", "").strip()
            item["nombre"] = clean_name
            existing_by_name[clean_name.lower()] = item

    updated_leads: list[dict] = []
    seen_names: set[str] = set()
    alerts_to_notify: list[dict] = []

    for t in threads:
        name = t["nombre"]
        key = name.lower()
        seen_names.add(key)
        prev = existing_by_name.get(key)
        msg = t["ultimo_mensaje"]
        pend = t["pendiente_respuesta"]
        is_omitted = any(o in key or key in o for o in omit_list)
        esc_flag, esc_reason = check_human_escalation(msg)
        prog = infer_program(msg)

        if prev is None:
            # Contacto 100% NUEVO en la bandeja
            primera_vez = "SI"
            tipo_contacto = "NUEVO" if pend else "NUEVO_RESPONDIDO"
            estado_lectura = "no_leido_nuevo" if pend else "visto_por_bandeja"
            estado_chat = "PENDIENTE_RESPUESTA" if pend else "RESPONDIDO"
            resp_enviada = "-" if pend else "Respuesta registrada en bandeja"
            notified_msg = ""
        else:
            prev_msg = str(prev.get("ultimo_mensaje", "")).strip()
            notified_msg = str(prev.get("ultimo_mensaje_notificado", "")).strip()
            msg_changed = (msg != prev_msg) and pend
            prev_estado = str(prev.get("estado_chat", "")).strip().upper()
            if msg_changed:
                primera_vez = "NO"
                tipo_contacto = "VOLVIO_A_ESCRIBIR"
                estado_lectura = "mensaje_nuevo_recibido"
                estado_chat = "PENDIENTE_RESPUESTA"
                resp_enviada = prev.get("respuesta_enviada", "-")
            elif prev_estado == "MANUAL_REVIEW":
                # Preservar escalamiento del supervisor mientras el usuario no envíe un mensaje nuevo
                primera_vez = prev.get("primera_vez", "SI")
                tipo_contacto = prev.get("tipo_contacto", "PENDIENTE")
                estado_lectura = prev.get("estado_lectura", "revision_manual")
                estado_chat = "MANUAL_REVIEW"
                resp_enviada = prev.get("respuesta_enviada", "-")
                esc_flag = "SI"
                esc_reason = prev.get("motivo_escalado") or esc_reason or "En revisión manual por Supervisor v4"
                pend = False
            else:
                primera_vez = prev.get("primera_vez", "SI")
                if pend:
                    tipo_contacto = (
                        "VOLVIO_A_ESCRIBIR"
                        if str(primera_vez).upper().startswith("NO")
                        else prev.get("tipo_contacto", "PENDIENTE")
                    )
                    estado_lectura = prev.get("estado_lectura", "pendiente_en_bandeja")
                    estado_chat = "PENDIENTE_RESPUESTA"
                    resp_enviada = prev.get("respuesta_enviada", "-")
                else:
                    tipo_contacto = "RESPONDIDO"
                    estado_lectura = "visto_por_bandeja"
                    estado_chat = "RESPONDIDO"
                    resp_enviada = prev.get("respuesta_enviada", "Respondido en bandeja")
            if prog == "Consulta general Posgrado UNAC" and prev.get("programa_interes"):
                prog = prev["programa_interes"]

        lead_entry = {
            "nombre": name,
            "canal": t["canal"],
            "ref_actual": t["ref"],
            "primera_vez": primera_vez,
            "tipo_contacto": tipo_contacto,
            "estado_lectura": estado_lectura,
            "estado_chat": "OMITIDO_MANUAL" if is_omitted else estado_chat,
            "pendiente": "NO (omitido manual)" if is_omitted else ("SI" if pend else "NO"),
            "programa_interes": prog,
            "requiere_asistencia_especializada": esc_flag,
            "motivo_escalado": esc_reason,
            "ultimo_mensaje": msg,
            "fecha_hilo": t["fecha_hilo"],
            "respuesta_enviada": resp_enviada,
            "ultimo_mensaje_notificado": notified_msg,
            "ultima_actualizacion": ts_iso,
        }

        t["primera_vez"] = primera_vez
        t["tipo_contacto"] = tipo_contacto
        t["omitido_manual"] = is_omitted
        t["requiere_asistencia_especializada"] = esc_flag

        if pend and not is_omitted and notified_msg != msg:
            alerts_to_notify.append(lead_entry)

        updated_leads.append(lead_entry)

    # Preserve older leads that scrolled past the visible top window
    for key, old_item in existing_by_name.items():
        if key not in seen_names:
            updated_leads.append(old_item)

    # Track comments and detect new comment summaries
    new_comment_alerts: list[dict] = []
    if skip_comments:
        updated_comments = mem.get("comentarios", [])
        active_post_comments = mem.get("comentarios_post_activo", [])
    else:
        prev_comments_by_post = {
            c.get("publicacion", ""): c for c in mem.get("comentarios", []) if isinstance(c, dict)
        }
        updated_comments = []
        for p in comments_data.get("publicaciones_con_comentarios", []):
            pub = p["publicacion"]
            summary = p["resumen_comentarios"]
            prev_c = prev_comments_by_post.get(pub)
            notified_sum = prev_c.get("ultimo_resumen_notificado", "") if prev_c else ""
            is_new_comment = (prev_c is None) or (prev_c.get("resumen_comentarios") != summary)
            c_entry = {
                "post_ref": p["post_ref"],
                "publicacion": pub,
                "resumen_comentarios": summary,
                "fecha": p["fecha"],
                "estado": "NUEVOS_COMENTARIOS" if is_new_comment else prev_c.get("estado", "PENDIENTE_REVISION"),
                "ultimo_resumen_notificado": notified_sum,
                "ultima_actualizacion": ts_iso,
            }
            if notified_sum != summary:
                new_comment_alerts.append(c_entry)
            updated_comments.append(c_entry)
        active_post_comments = comments_data.get("comentarios_post_activo", [])

    mem_out = {
        "actualizado": ts_iso,
        "modo": cfg.get("modo", "supervision_interactiva"),
        "total_leads": len(updated_leads),
        "total_publicaciones_con_comentarios": len(updated_comments),
        "leads": updated_leads,
        "comentarios": updated_comments,
        "comentarios_post_activo": active_post_comments,
    }
    mem_path.write_text(json.dumps(mem_out, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    # Sincronizar con SQLite WAL (CQRS lectura rápida) y TXT legible
    upsert_leads_batch(updated_leads)
    write_leads_txt(txt_path, cfg, mem_out, ts_iso)
    return mem_out, alerts_to_notify, new_comment_alerts


def write_leads_txt(txt_path: pathlib.Path, cfg: dict, mem_out: dict, ts_iso: str) -> None:
    leads = mem_out.get("leads", [])
    pend_count = sum(1 for l in leads if str(l.get("pendiente", "")).startswith("SI"))
    nuevos_count = sum(1 for l in leads if l.get("tipo_contacto") == "NUEVO")
    volvio_count = sum(1 for l in leads if l.get("tipo_contacto") == "VOLVIO_A_ESCRIBIR")

    lines = [
        "======================================================================",
        "REGISTRO DETALLADO DE LEADS — META BUSINESS SUITE (POSGRADO UNAC 2026B)",
        f"Actualizado: {ts_iso} | Modo: {cfg.get('modo', 'supervision_interactiva')}",
        "Horarios de atención fluida: 08:00-13:00 y 15:00-17:00 (America/Lima)",
        f"Total leads: {len(leads)} | Pendientes: {pend_count} | Nuevos: {nuevos_count} | Volvieron a escribir: {volvio_count}",
        "======================================================================",
        "",
        "--- SECCIÓN 1: BANDEJA DE ENTRADA (MESSENGER / INSTAGRAM) ---",
    ]
    for idx, l in enumerate(leads, 1):
        lines.extend(
            [
                f"[{idx:02d}] {l['nombre']}  [{l.get('tipo_contacto', 'REGISTRADO')}]",
                f"     Canal / Ref:           {l.get('canal', 'Messenger')} (ref={l.get('ref_actual', '-')})",
                f"     ¿Primera vez?:         {l.get('primera_vez', 'SI')}",
                f"     Estado lectura/chat:   {l.get('estado_lectura', '-')} | {l.get('estado_chat', '-')}",
                f"     ¿Pendiente respuesta?: {l.get('pendiente', 'NO')}",
                f"     Programa de interés:   {l.get('programa_interes', 'Por confirmar')}",
                f"     ¿Asistencia humana?:   {l.get('requiere_asistencia_especializada', 'NO')} ({l.get('motivo_escalado', '-')})",
                f"     Último mensaje visto:  {l.get('ultimo_mensaje', '-')} ({l.get('fecha_hilo', '-')})",
                f"     Respuesta enviada:     {l.get('respuesta_enviada', '-')}",
                f"     Última actualización:  {l.get('ultima_actualizacion', ts_iso)}",
                "----------------------------------------------------------------------",
            ]
        )

    lines.append("")
    lines.append("--- SECCIÓN 2: PUBLICACIONES CON COMENTARIOS EN FACEBOOK ---")
    for idx, c in enumerate(mem_out.get("comentarios", []), 1):
        lines.extend(
            [
                f"[C{idx:02d}] Publicación ({c.get('fecha', '-')}) [ref={c.get('post_ref', '-')}]: {c.get('publicacion', '-')}",
                f"      Actividad detectada: {c.get('resumen_comentarios', '-')}",
                f"      Estado:              {c.get('estado', 'PENDIENTE_REVISION')}",
                "----------------------------------------------------------------------",
            ]
        )

    active_comments = mem_out.get("comentarios_post_activo", [])
    if active_comments:
        lines.append("")
        lines.append("--- SECCIÓN 3: COMENTARIOS INDIVIDUALES VISIBLES (CON BOTONES DE REACCIÓN Y RESPUESTA) ---")
        for idx, ac in enumerate(active_comments, 1):
            lines.append(
                f"  ({idx}) {ac['autor']} ({ac['hace']}): \"{ac['texto']}\" "
                f"[like_ref={ac['like_ref'] or '-'} | react_ref={ac['react_ref'] or '-'} | reply_ref={ac['reply_ref'] or '-'}]"
            )

    txt_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def send_telegram_alert(
    cfg: dict,
    mem_out: dict,
    alerts: list[dict],
    comment_alerts: list[dict],
    sched_msg: str,
) -> bool:
    token = load_env_token("TELEGRAM_BOT_TOKEN")
    chat_id = str(cfg.get("reporte_telegram_id", "YOUR_TELEGRAM_CHAT_ID")).strip()
    if not token or not chat_id:
        return False

    msg_lines = [
        "🔔 *ALERTA META BUSINESS SUITE — POSGRADO UNAC*",
        f"🕒 `{sched_msg}`",
        "",
    ]

    if alerts:
        msg_lines.append("💬 *Mensajes en Bandeja pendientes de respuesta:*")
        for a in alerts:
            badge = "🆕 NUEVO (1ra vez)" if a["tipo_contacto"] == "NUEVO" else "🔄 VOLVIÓ A ESCRIBIR"
            msg_lines.append(
                f"• *{a['nombre']}* — `{badge}` ({a['canal']}, {a['fecha_hilo']})\n"
                f"  📩 _{a['ultimo_mensaje']}_\n"
                f"  🎯 Interés: {a['programa_interes']}"
            )
        msg_lines.append("")

    if comment_alerts:
        msg_lines.append("🗨️ *Publicaciones con comentarios por revisar/reaccionar:*")
        for c in comment_alerts[:4]:
            msg_lines.append(f"• _{c['resumen_comentarios']}_ ({c['fecha']})")
        msg_lines.append("")

    msg_lines.extend(
        [
            "⚡ *¿Qué modalidad deseas aplicar? (respóndeme aquí en lenguaje natural):*",
            "1️⃣ *Responder ahora a alguien:* _\"Responde ahora a Karen\"_ o _\"Responde ahora a Edgar\"_",
            "2️⃣ *Pasada automatizada completa:* _\"Haz una pasada automatizada a todos los pendientes\"_",
            "3️⃣ *Elegir a quién sí y a quién no:* _\"Responde a Karen y Edgar, pero no respondas a Rogel\"_",
            "4️⃣ *Comentarios / Reacciones:* _\"Reacciona con Me gusta y responde a los comentarios\"_",
            "5️⃣ *Esperar al ciclo (25-30 min):* Si prefieres esperar al ciclo programado, no necesitas hacer nada.",
        ]
    )

    text = "\n".join(msg_lines)
    inbox_parts = sorted(f"{a.get('nombre', '')}:{str(a.get('ultimo_mensaje', ''))[:40]}" for a in alerts)
    comm_parts = sorted(f"{str(c.get('publicacion', ''))[:30]}:{str(c.get('resumen_comentarios', ''))[:40]}" for c in comment_alerts)
    idem_payload = f"INBOX[{'||'.join(inbox_parts)}]#COMM[{'||'.join(comm_parts)}]"
    idem_key = make_idempotency_key("telegram_alert", chat_id, idem_payload)
    if not outbox_begin(idem_key, "telegram_alert", chat_id, {"alerts_count": len(alerts), "comments_count": len(comment_alerts)}):
        return False

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    ok = False
    last_err = ""
    for parse_mode in ("Markdown", None):
        params = {"chat_id": chat_id, "text": text}
        if parse_mode:
            params["parse_mode"] = parse_mode
        payload = urllib.parse.urlencode(params).encode("utf-8")
        req = urllib.request.Request(url, data=payload, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                ok = resp.status == 200
            if ok:
                break
        except Exception as exc:
            last_err = str(exc)
            continue
    outbox_mark(idem_key, "SENT" if ok else "FAILED", "" if ok else (last_err or "non-200"))

    if ok:
        # Update ultimo_mensaje_notificado so we don't repeat the same alert
        alert_names = {a["nombre"] for a in alerts}
        for l in mem_out.get("leads", []):
            if l.get("nombre") in alert_names:
                l["ultimo_mensaje_notificado"] = l.get("ultimo_mensaje", "")
        alert_pubs = {c["publicacion"] for c in comment_alerts}
        for c in mem_out.get("comentarios", []):
            if c.get("publicacion") in alert_pubs:
                c["ultimo_resumen_notificado"] = c.get("resumen_comentarios", "")
        pathlib.Path(cfg["archivo_memoria_json"]).write_text(
            json.dumps(mem_out, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
    return ok


def main() -> int:
    parser = argparse.ArgumentParser(description="Escáner 0-tokens de Meta Business Suite (Bandeja + Comentarios)")
    parser.add_argument("--notify-telegram", action="store_true", help="Envía alerta a Telegram si detecta nuevos mensajes o comentarios")
    parser.add_argument("--force-notify", action="store_true", help="Fuerza el envío de la alerta a Telegram con todos los pendientes actuales")
    parser.add_argument("--skip-comments", action="store_true", help="Omite la navegación a la pestaña Comentarios de Facebook")
    parser.add_argument("--include-instagram", action="store_true", help="Escanea también la pestaña Instagram Direct")
    args = parser.parse_args()

    cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
    profile = cfg.get("perfil_navegador", "meta-business")
    url_inbox = cfg["url_bandeja"]
    url_ig = cfg.get("url_instagram", "https://business.facebook.com/latest/inbox/instagram_direct?asset_id=YOUR_META_ASSET_ID")
    url_comments = cfg.get(
        "url_comentarios_fb",
        "https://business.facebook.com/latest/inbox/facebook?asset_id=YOUR_META_ASSET_ID",
    )

    global LIVE_WINDOW_ACTIVE, LIVE_WINDOW_TS
    init_db()
    with browser_lock(owner="meta_inbox_scan"):
        chromium_alive = False
        already_on_inbox = False
        try:
            with urllib.request.urlopen("http://127.0.0.1:18801/json/list", timeout=1.2) as _resp:
                _targets = json.loads(_resp.read().decode("utf-8"))
            chromium_alive = True
            already_on_inbox = any(
                t.get("type") == "page" and "business.facebook.com/latest/inbox/all" in str(t.get("url") or "")
                for t in _targets
            )
        except Exception:
            chromium_alive = False
            already_on_inbox = False
        if not chromium_alive:
            run_browser(profile, "start")
        if not already_on_inbox:
            run_browser(profile, "navigate", url_inbox)
        snap_inbox = run_browser(profile, "snapshot", "--limit", "220")
        if already_on_inbox and ("todos los mensajes" not in snap_inbox.lower() and "messenger" not in snap_inbox.lower()):
            run_browser(profile, "navigate", url_inbox)
            snap_inbox = run_browser(profile, "snapshot", "--limit", "220")
            already_on_inbox = False

        low = snap_inbox.lower()
        ts_now = now_lima()
        ts_iso = ts_now.isoformat(timespec="seconds")
        in_sched, sched_msg = in_attention_schedule(cfg, ts_now)

        # Check live window state from previous scan
        live_active = check_live_window(ts_now)

        if "loginpage" in low or "iniciar sesión" in low or "log in to facebook" in low:
            record_event("scanner", "scan_blocked_login", "meta-business", "login_required")
            print(json.dumps({"ok": False, "ts": ts_iso, "session_ok": False, "reason": "login_required", "live_window": live_active}, ensure_ascii=False))
            return 0

        badges = parse_badges(snap_inbox)
        threads = parse_inbox_threads(snap_inbox)
        seen_thread_names = {t["nombre"].lower() for t in threads}

        # Classify message types for each thread and set live window if new message
        for t in threads:
            msg = t["ultimo_mensaje"]
            t["model_type"] = classify_message_type(msg)
            
            # Set live window if new or recurring message detected
            pend = t.get("pendiente_respuesta", False)
            name = t["nombre"].lower()
            if pend and not any(o in name or name in o for o in cfg.get("omitir_contactos", [])):
                if LIVE_WINDOW_ACTIVE:
                    # Extend live window - keep active
                    LIVE_WINDOW_TS = ts_now
                else:
                    # Start new live window
                    LIVE_WINDOW_ACTIVE = True
                    LIVE_WINDOW_TS = ts_now
                try:
                    lw_file = pathlib.Path(os.path.join(os.path.expanduser("~"), "Proyectos/openclaw-hub/memorias/live_window.json"))
                    lw_file.parent.mkdir(parents=True, exist_ok=True)
                    lw_file.write_text(json.dumps({
                        "active": True,
                        "updated_at": ts_iso,
                        "expires_at": (ts_now + dt.timedelta(seconds=LIVE_WINDOW_DURATION)).isoformat(timespec="seconds"),
                        "duration_sec": LIVE_WINDOW_DURATION,
                        "last_contact": t["nombre"],
                        "model_type": t.get("model_type", "answers"),
                    }, ensure_ascii=False, indent=2), encoding="utf-8")
                except Exception:
                    pass

        # También revisar el filtro "No leídos" para no perder ningún mensaje sin leer más antiguo (ej. Sergio Medina)
        m_unread = re.search(r'button "No leídos" \[ref=([a-z0-9]+)\]', snap_inbox)
        if m_unread:
            try:
                run_browser(profile, "click", m_unread.group(1))
                time.sleep(1.8)
                snap_unread = run_browser(profile, "snapshot", "--limit", "240")
                for ut in parse_inbox_threads(snap_unread):
                    if ut["nombre"].lower() not in seen_thread_names:
                        threads.append(ut)
                        seen_thread_names.add(ut["nombre"].lower())
                m_unread_off = re.search(r'button "No leídos" \[ref=([a-z0-9]+)\]', snap_unread)
                if m_unread_off:
                    run_browser(profile, "click", m_unread_off.group(1))
                    time.sleep(0.8)
            except Exception:
                pass

        # También revisar Instagram Direct si --include-instagram está activo
        if args.include_instagram:
            try:
                run_browser(profile, "navigate", url_ig)
                time.sleep(1.5)
                snap_ig = run_browser(profile, "snapshot", "--limit", "220")
                for igt in parse_inbox_threads(snap_ig):
                    igt["canal"] = "Instagram"
                    # Ignorar spam phishing de forma automática
                    if any(sp in igt["ultimo_mensaje"].lower() for sp in ("verificacion-de-cuenta", "badge-azul", "ln.run/")):
                        igt["pendiente_respuesta"] = False
                        igt["respondido_por_pagina"] = True
                    if igt["nombre"].lower() not in seen_thread_names:
                        threads.append(igt)
                        seen_thread_names.add(igt["nombre"].lower())
                run_browser(profile, "navigate", url_inbox)
            except Exception:
                pass

        # Pipeline A (Inbox puro): los comentarios ahora son escaneados exclusivamente por meta_comments_scan.py (Pipeline B).
        # --skip-comments se conserva como flag no-op retrocompatible.
        comments_data = {"publicaciones_con_comentarios": [], "comentarios_post_activo": []}

    # Check live window expiry after processing
    check_live_window(ts_now)

    record_event("scanner", "meta_inbox_scan", "meta-business", "ok", {"hilos_visibles": len(threads), "live_window_active": LIVE_WINDOW_ACTIVE})

    mem_out, alerts, _ = sync_memory_and_detect(
        cfg, threads, comments_data, ts_iso, skip_comments=True
    )
    comment_alerts = []

    if args.force_notify:
        alerts = [l for l in mem_out.get("leads", []) if str(l.get("pendiente", "")).startswith("SI")]
        comment_alerts = mem_out.get("comentarios", [])

    telegram_sent = False
    if (args.notify_telegram or args.force_notify) and (alerts or comment_alerts):
        try:
            telegram_sent = send_telegram_alert(cfg, mem_out, alerts, comment_alerts, sched_msg)
        except Exception as exc:
            telegram_sent = False
            sys.stderr.write(f"WARN: No se pudo enviar alerta Telegram: {exc}\n")

    pendientes = [l for l in mem_out.get("leads", []) if str(l.get("pendiente", "")).startswith("SI")]
    nuevos = [l for l in pendientes if l.get("tipo_contacto") == "NUEVO"]
    volvieron = [l for l in pendientes if l.get("tipo_contacto") == "VOLVIO_A_ESCRIBIR"]

    out = {
        "ok": True,
        "ts": ts_iso,
        "modo": cfg.get("modo", "supervision_interactiva"),
        "horario_atencion": {
            "en_horario_fluido": in_sched,
            "detalle": sched_msg,
        },
        "contadores": badges,
        "hilos_visibles": len(threads),
        "pendientes_totales": len(pendientes),
        "contactos_nuevos_detectados": len(nuevos),
        "contactos_que_volvieron_a_escribir": len(volvieron),
        "alerta_telegram_enviada": telegram_sent,
        "pendientes_para_responder": pendientes,
        "publicaciones_con_comentarios": comments_data["publicaciones_con_comentarios"],
        "comentarios_visibles_post_activo": comments_data["comentarios_post_activo"],
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False))
        sys.exit(1)
