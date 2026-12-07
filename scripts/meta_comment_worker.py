#!/usr/bin/env python3
"""Motor Automático de Comentarios y Reacciones FB/IG con Memoria SQLite y Goteo Gradual.

- Sincroniza publicaciones y comentarios desde leads_memoria.json hacia openclaw_hub.db (fb_posts, fb_comments).
- Clasifica cada comentario según contexto de publicación: INFO_ACADEMICA, FELICITACION, STICKER, QUEJA_ESCALAR, OTRO.
- Genera respuestas naturales contextualizadas usando el balanceador multi-modelo (model_router.py) + filtro anti-bot.
- Aplica goteo gradual (drip-feed: máx. 2-3/h en backlog con pausas 8-22 min; tiempo real 2-5 min cuando PENDING == 0).
"""

from __future__ import annotations
import os

import argparse
import json
import pathlib
import random
import subprocess
import sys
from typing import Any

HUB = pathlib.Path(os.environ.get("OPENCLAW_HUB_DIR", str(pathlib.Path(__file__).resolve().parent.parent)))
SCRIPTS_DIR = HUB / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import hub_core as hc
import model_router as mr

CFG_PATH = HUB / "config" / "meta_business.json"
MEM_PATH = HUB / "memorias" / "leads_memoria.json"
SEND_SCRIPT = str(SCRIPTS_DIR / "meta_comment_send.py")


def classify_comment_intent(text: str) -> str:
    low = (text or "").strip().lower()
    if not low or "sticker" in low or "gif" in low or "reacción visual" in low:
        return "STICKER"
    if any(k in low for k in ("queja", "reclamo", "estafa", "pésimo", "pesimo", "nunca responden", "demoran", "problema")):
        return "QUEJA_ESCALAR"
    if any(k in low for k in ("info", "información", "informacion", "precio", "costo", "cuanto", "cuánto", "maestr", "doctorad", "especialidad", "inscripc", "admisión", "admision", "requisitos", "horario", "modalidad", "sede", "donde", "dónde", "link", "enlace", "whatsapp")):
        return "INFO_ACADEMICA"
    if any(k in low for k in ("felicidades", "feliz", "felicitaciones", "excelente", "bravo", "éxitos", "exitos", "saludos", "bendiciones", "buen logro", "sigan adelante", "aplausos")):
        return "FELICITACION"
    return "OTRO"


def sync_comments_to_db() -> dict[str, int]:
    """Retorna conteos actuales de SQLite (0 tokens, sin sobreescribir desde leads_memoria.json)."""
    hc.init_db()
    with hc.get_conn() as conn:
        posts_cnt = conn.execute("SELECT COUNT(*) AS c FROM fb_posts").fetchone()["c"]
        pend_cnt = conn.execute("SELECT COUNT(*) AS c FROM fb_comments WHERE status='PENDING' AND COALESCE(page_already_replied, 0)=0").fetchone()["c"]
    return {"posts": posts_cnt, "comments_pending": pend_cnt}


def generate_natural_comment_reply(post_title: str, autor: str, texto: str, intent: str) -> tuple[str, str, int]:
    """Genera una respuesta breve y natural adaptada a la publicación evitando repetir aperturas recientes."""
    hc.init_db()
    recent_replies: list[str] = []
    with hc.get_conn() as conn:
        rows = conn.execute("SELECT reply_text FROM fb_comment_actions WHERE reply_text != '' ORDER BY id DESC LIMIT 5").fetchall()
        recent_replies = [r["reply_text"] for r in rows]

    rag = hc.rag_lookup_fts5(f"{post_title} {texto}", limit=2)
    chunks = rag.get("chunks", []) if isinstance(rag, dict) else []
    rag_snippet = (
        "\n".join([f"- {c.get('title', '')}: {str(c.get('snippet', ''))[:180]}" for c in chunks])
        if chunks
        else "Posgrado UNAC: https://posgradounac.edu.pe/ | WhatsApp oficial: +51 900 000 000"
    )

    avoid_block = "\n".join(f"- {x}" for x in recent_replies) if recent_replies else "(ninguna)"
    impeccable_brief = mr.load_impeccable_copy_skill()
    sys_prompt = (
        "Eres el asesor institucional de la Escuela de Posgrado de la UNAC (Perú) respondiendo un comentario público de Facebook. "
        f"{impeccable_brief}\n"
        "REGLAS ESTRICTAS PARA COMENTARIOS PÚBLICOS:\n"
        "- Trato SIEMPRE formal de 'usted' (PROHIBIDO tutear: nada de 'tu', 'te', 'puedes', 'revisa').\n"
        "- Muy natural, cordial y breve: 1 sola burbuja de 1 o 2 frases, máximo 210 caracteres.\n"
        "- NO suenes a plantilla, NO uses listas con '/', NO uses Markdown, NO repitas palabras ni devuelvas JSON.\n"
        "- Si piden información académica, incluye https://posgradounac.edu.pe/ o el WhatsApp oficial +51 900 000 000 e invítele a escribirnos por mensaje interno.\n"
        "- NO repitas ninguna apertura similar a estas respuestas recientes:\n" + avoid_block
    )
    user_prompt = f"Publicación: {post_title}\nAutor: {autor}\nComentario: {texto}\nIntención: {intent}\nDatos oficiales:\n{rag_snippet}"

    import agent_bus as bus
    providers = mr._load_providers()
    candidates = mr._rank_candidates_balanced(mr.TASK_ROUTING["comments"][1])
    for spec in candidates:
        res = mr._resolve_model(spec, providers)
        if not res:
            continue
        base_url, api_key, model_id = res
        try:
            raw, tin, tout = mr._call_chat_completion(base_url, api_key, model_id, sys_prompt, user_prompt, timeout=9.0)
            clean = mr.sanitize_human_reply(raw.replace("---", " "))
            if clean and not clean.startswith("{"):
                clean = bus._truncate_clean(clean, max_len=215)
                val = bus.validate_editorial_and_policy([clean], channel="meta_comment", intent=intent, target=autor, auto_repair=True, record_report=False)
                if val["repaired_messages"] and not val["blocked"]:
                    mr._record_model_stat(spec, 1200.0, tin, tout)
                    return val["repaired_messages"][0], spec, tin + tout
        except Exception as exc:
            mr._record_model_stat(spec, 0.0, 0, 0, is_429=("429" in str(exc)), is_error=True)
            continue

    first = autor.strip().split()[0].capitalize() if (autor or "").strip() else ""
    voc = f", {first}" if first else ""
    fallback = (
        f"Muchas gracias por su consulta{voc}. Puede revisar los detalles en https://posgradounac.edu.pe/ o escribirnos por mensaje interno o al WhatsApp +51 900 000 000."
        if intent == "INFO_ACADEMICA"
        else f"Muchas gracias por sus palabras{voc}. Reciba un cordial saludo de la Escuela de Posgrado UNAC."
    )
    return mr.enforce_official_phone(fallback), "fallback:template", 0


def _in_work_hours(cfg: dict[str, Any]) -> bool:
    hhmm = hc.dt.datetime.now(hc.LIMA_TZ).strftime("%H:%M")
    for w in cfg.get("horarios_atencion_fluida", [{"inicio": "08:00", "fin": "13:00"}, {"inicio": "15:00", "fin": "17:00"}]):
        if str(w.get("inicio", "08:00")) <= hhmm <= str(w.get("fin", "13:00")):
            return True
    return False


def check_drip_quota(cfg: dict[str, Any], force_step: bool = False) -> tuple[bool, str, int, int]:
    """Verifica modos unificados (automatico_horario_laboral, pasada_automatizada, supervision_interactiva, pausado) + goteo gradual."""
    ccfg = cfg.get("comentarios_config", {})
    global_mode = str(cfg.get("modo", "automatico_horario_laboral")).lower()
    comm_mode = str(ccfg.get("modo", global_mode)).lower()

    if not force_step:
        if global_mode == "pausado" or comm_mode == "pausado":
            return False, "modo_pausado", 0, 0
        if global_mode == "supervision_interactiva" or comm_mode == "supervision_interactiva":
            return False, "modo_supervision_esperando_aprobacion", 0, 0
        if (comm_mode == "automatico_horario_laboral" or (comm_mode == "goteo_gradual" and global_mode == "automatico_horario_laboral")) and not _in_work_hours(cfg):
            return False, "fuera_de_horario_laboral", 0, 0

    max_per_hour = int(ccfg.get("max_por_hora", 3))
    min_gap_sec = int(ccfg.get("pausa_min_seg", 480))  # 8 min en backlog

    hc.init_db()
    with hc.get_conn() as conn:
        pending_count = conn.execute("SELECT COUNT(*) AS c FROM fb_comments WHERE status='PENDING' AND COALESCE(page_already_replied,0)=0").fetchone()["c"]
        hour_ago = (hc.dt.datetime.now(hc.LIMA_TZ) - hc.dt.timedelta(hours=1)).isoformat(timespec="seconds")
        done_hour = conn.execute("SELECT COUNT(*) AS c FROM fb_comment_actions WHERE created_at >= ?", (hour_ago,)).fetchone()["c"]
        last_row = conn.execute("SELECT created_at FROM fb_comment_actions ORDER BY id DESC LIMIT 1").fetchone()

    if comm_mode in ("tiempo_real", "pasada_automatizada") or pending_count <= 1:
        min_gap_sec = int(ccfg.get("pausa_tiempo_real_seg", 120))  # 2 min en tiempo real

    if not force_step and done_hour >= max_per_hour:
        return False, f"cuota_horaria_alcanzada ({done_hour}/{max_per_hour})", done_hour, max_per_hour

    if not force_step and last_row and last_row["created_at"]:
        try:
            last_dt = hc.dt.datetime.fromisoformat(last_row["created_at"])
            elapsed = (hc.dt.datetime.now(hc.LIMA_TZ) - last_dt).total_seconds()
            if elapsed < min_gap_sec:
                return False, f"esperando_goteo ({int(min_gap_sec - elapsed)}s restantes)", done_hour, max_per_hour
        except Exception:
            pass
    return True, "ok", done_hour, max_per_hour


def analyze_post_marketing_strategy(post_row: dict[str, Any]) -> dict[str, str]:
    """Asistente 1 (Analista de Publicación — Marketing Posgrado UNAC):
    Analiza el título, texto completo y tema de la publicación para definir el objetivo comunicacional y tono.
    """
    from meta_comments_scan import classify_post_topic

    title = str(post_row.get("post_title") or "").strip()
    full_text = str(post_row.get("post_full_text") or "").strip()
    combined = f"{title} {full_text}".strip()
    topic = str(post_row.get("post_topic") or "GENERAL").strip().upper()
    if topic == "GENERAL" or not topic:
        topic = classify_post_topic(combined)

    strategy_map = {
        "ADMISION_PROGRAMAS": {
            "objetivo": "Captación de postulantes y conversión a inscripción 2026-B",
            "tono": "Ejecutivo, orientador y persuasivo",
            "cta": "Invitar a postular en https://posgradounac.edu.pe/INSCRIPCION/ o consultar al WhatsApp +51 900 000 000",
        },
        "INVESTIGACION": {
            "objetivo": "Posicionamiento académico y difusión científica de la EPG-UNAC",
            "tono": "Académico, inspirador y formal",
            "cta": "Destacar el impacto investigativo y el portal https://posgradounac.edu.pe/",
        },
        "ANIVERSARIO_LOGRO": {
            "objetivo": "Fidelización institucional y reconocimiento a la comunidad universitaria",
            "tono": "Cálido, institucional y agradecido",
            "cta": "Agradecer el saludo en nombre de la Escuela de Posgrado UNAC sin saturar con enlaces de venta",
        },
        "EVENTO_ENVIVO": {
            "objetivo": "Engagement de audiencia en transmisión o evento institucional (HR Fest / Webinar)",
            "tono": "Dinámico, cercano y cordial",
            "cta": "Agradecer la sintonía/participación y recordar los canales oficiales si consultan programas",
        },
        "SEDE_SAN_ISIDRO": {
            "objetivo": "Difusión de infraestructura y presencia institucional (Sede San Isidro / Callao)",
            "tono": "Corporativo y moderno",
            "cta": "Brindar orientación sobre programas y atención en https://posgradounac.edu.pe/",
        },
    }
    strat = strategy_map.get(
        topic,
        {
            "objetivo": "Presencia de marca institucional Posgrado UNAC",
            "tono": "Formal, cordial y cercano",
            "cta": "Orientar hacia https://posgradounac.edu.pe/ solo si el usuario solicita información",
        },
    )
    return {"post_topic": topic, **strat}


def decide_comment_marketing_action(
    post_strategy: dict[str, str],
    comment_row: dict[str, Any],
    already_replied_authors_in_post: set[str] | None = None,
) -> dict[str, Any]:
    """Asistente 2 (Triaje & Decisión Marketing — 'Responder SOLO si es necesario'):
    Decide si una interacción en la publicación requiere:
    - 'none': si no hay comentario o ya fue atendido.
    - 'escalate': si es queja/reclamo delicado (QUEJA_ESCALAR).
    - 'react': solo reacción 'Me gusta' (para STICKER, GIF, emojis, etiquetas sin texto, o felicitaciones repetidas del mismo autor).
    - 'reply': reacción 'Me gusta' + respuesta escrita breve (para INFO_ACADEMICA, preguntas con '?', o primera FELICITACION relevante con texto >= 15 chars).
    """
    autor = str(comment_row.get("autor") or "").strip()
    texto = str(comment_row.get("texto") or "").strip()
    low = texto.lower()
    intent = str(comment_row.get("intent_type") or "").upper()
    if not intent or intent == "OTRO":
        intent = classify_comment_intent(texto)

    if int(comment_row.get("page_already_replied") or 0) == 1:
        return {"action": "none", "reply_needed": False, "reason": "La página ya respondió previamente a este comentario."}

    if intent == "QUEJA_ESCALAR":
        return {"action": "escalate", "reply_needed": False, "reason": "Queja o reclamo detectado: escalar a revisión humana sin respuesta pública automática."}

    if intent == "STICKER" or len(low) < 4 or "sticker" in low or "gif" in low or "reacción visual" in low:
        return {
            "action": "react",
            "reply_needed": False,
            "reason": "Comentario visual (Sticker/GIF/emoji): basta con reaccionar 'Me gusta' para agradecer sin saturar el hilo.",
        }

    if intent == "INFO_ACADEMICA" or "?" in texto:
        return {
            "action": "reply",
            "reply_needed": True,
            "reason": f"Consulta o pregunta directa en publicación ({post_strategy.get('post_topic')}): requiere reacción 'Me gusta' + respuesta orientadora con datos oficiales.",
        }

    if intent == "FELICITACION":
        seen = already_replied_authors_in_post or set()
        if autor.lower() in seen:
            return {
                "action": "react",
                "reply_needed": False,
                "reason": f"Autor '{autor}' ya recibió respuesta textual reciente: solo reaccionar 'Me gusta' para evitar respuestas repetitivas.",
            }
        if len(texto) >= 15:
            return {
                "action": "reply",
                "reply_needed": True,
                "reason": "Felicitación institucional con mensaje completo: amerita reacción 'Me gusta' + agradecimiento breve y cálido.",
            }
        return {
            "action": "react",
            "reply_needed": False,
            "reason": "Saludo corto: suficiente con reacción 'Me gusta'.",
        }

    return {
        "action": "react",
        "reply_needed": False,
        "reason": "Comentario general sin pregunta explícita: solo reaccionar 'Me gusta' (responder texto no es necesario).",
    }


def evaluate_top_posts_marketing(limit_posts: int = 5, execute: bool = False, dry_run: bool = True) -> dict[str, Any]:
    """Analiza las `limit_posts` publicaciones de Facebook como un equipo de Marketing con sus asistentes:
    1. Analiza cada publicación (tema, objetivo comunicacional, tono y CTA).
    2. Evalúa sus comentarios decidiendo si solo reaccionar ('Me gusta'), responder + reaccionar (solo si es necesario), o mantener en observación si aún no tiene comentarios.
    3. Opcionalmente encola/ejecuta en Browser Actor v4 (`dry_run=True` por defecto).
    """
    hc.init_db()
    with hc.get_conn() as conn:
        posts = [dict(r) for r in conn.execute("SELECT * FROM fb_posts ORDER BY last_seen_at DESC LIMIT ?", (limit_posts,)).fetchall()]
        replied_authors = {
            str(r["autor"]).strip().lower()
            for r in conn.execute("SELECT DISTINCT autor FROM fb_comment_actions WHERE action_type='REPLY'").fetchall()
        }

    report_posts: list[dict[str, Any]] = []
    for idx, p in enumerate(posts, 1):
        strat = analyze_post_marketing_strategy(p)
        # Actualizar post_topic en BD si estaba en GENERAL y el clasificador detectó uno específico
        if p.get("post_topic") in ("", "GENERAL") and strat["post_topic"] != "GENERAL":
            with hc.get_conn() as conn:
                conn.execute("UPDATE fb_posts SET post_topic=? WHERE post_hash=?", (strat["post_topic"], p["post_hash"]))
                conn.commit()

        with hc.get_conn() as conn:
            comments = [
                dict(c)
                for c in conn.execute(
                    "SELECT * FROM fb_comments WHERE post_hash=? ORDER BY created_at ASC",
                    (p["post_hash"],),
                ).fetchall()
            ]

        post_decisions: list[dict[str, Any]] = []
        if not comments:
            post_decisions.append(
                {
                    "comment_hash": None,
                    "autor": "-",
                    "texto": "(Publicación sin comentarios de usuarios aún)",
                    "intent_type": "SIN_COMENTARIOS",
                    "decision_action": "none",
                    "reply_needed": False,
                    "marketing_rationale": "Publicación analizada y monitoreada. Al no tener comentarios externos, no se auto-comenta para preservar autenticidad orgánica.",
                    "generated_reply": "",
                }
            )
        else:
            for c in comments:
                dec = decide_comment_marketing_action(strat, c, already_replied_authors_in_post=replied_authors)
                gen_reply = ""
                model_used = "0-tokens:marketing_triage"
                exec_res = None
                if dec["action"] == "reply" and dec["reply_needed"]:
                    post_ctx = f"{p['post_title']} [{strat['post_topic']} — {strat['objetivo']}]"
                    gen_reply, model_used, _ = generate_natural_comment_reply(
                        post_ctx, c["autor"], c["texto"], c["intent_type"]
                    )
                    replied_authors.add(str(c["autor"]).strip().lower())
                if execute and c.get("status") == "PENDING" and dec["action"] in ("react", "reply"):
                    exec_res = execute_comment_action(
                        c["comment_hash"],
                        dec["action"],
                        custom_reply=gen_reply,
                        dry_run=dry_run,
                    )
                post_decisions.append(
                    {
                        "comment_hash": c["comment_hash"],
                        "autor": c["autor"],
                        "texto": c["texto"],
                        "status_db": c["status"],
                        "intent_type": c["intent_type"],
                        "decision_action": dec["action"],
                        "reply_needed": dec["reply_needed"],
                        "marketing_rationale": dec["reason"],
                        "generated_reply": gen_reply,
                        "model_used": model_used,
                        "execution_result": exec_res,
                    }
                )

        report_posts.append(
            {
                "post_index": idx,
                "post_hash": p["post_hash"],
                "post_title": p["post_title"],
                "marketing_analysis": strat,
                "comments_total": len(comments),
                "assistant_decisions": post_decisions,
            }
        )

    return {
        "ok": True,
        "posts_analyzed": len(report_posts),
        "execute_mode": execute,
        "dry_run": dry_run,
        "posts": report_posts,
    }


def draft_comment_to_outbox(comment_hash: str, action: str = "", custom_reply: str = "") -> dict[str, Any]:
    """Redacta/prepara en memoria una acción de comentario FB (react o reply+react) y la encola en outbox como DRAFTED (v4)."""
    hc.init_db()
    with hc.get_conn() as conn:
        row = conn.execute(
            """SELECT c.*, p.post_title, p.post_full_text, p.post_topic FROM fb_comments c
               LEFT JOIN fb_posts p ON p.post_hash = c.post_hash
               WHERE c.comment_hash = ?""",
            (comment_hash,),
        ).fetchone()
    if not row:
        return {"ok": False, "error": "comment_not_found"}

    intent = str(row["intent_type"] or "OTRO").upper()
    strat = analyze_post_marketing_strategy(dict(row))
    triage = decide_comment_marketing_action(strat, dict(row))
    chosen_action = action or (triage["action"] if triage["action"] in ("react", "reply") else "react")
    reply_text = custom_reply.strip()
    model_used = "manual" if reply_text else "deterministic_react"
    tokens_used = 0
    post_ctx = f"{row['post_title'] or ''} ({strat['post_topic']} — {strat['objetivo']}) — {(row['post_full_text'] or '')[:220]}"
    if chosen_action == "reply" and not reply_text:
        reply_text, model_used, tokens_used = generate_natural_comment_reply(
            post_ctx, row["autor"], row["texto"], intent
        )

    idem_key = hc.make_idempotency_key("meta_comment", row["autor"], f"{comment_hash}:{chosen_action}")
    payload = {
        "comment_hash": comment_hash,
        "post_hash": row["post_hash"],
        "post_title": str(row["post_title"] or "")[:80],
        "author": row["autor"],
        "action": chosen_action,
        "reply_text": reply_text,
        "messages": [reply_text or f"[Reacción Me gusta a {row['autor']}]"],
        "model_used": model_used,
        "tokens_used": tokens_used,
        "like_ref": row["like_ref"] or "",
        "reply_ref": row["reply_ref"] or "",
    }
    enq = hc.outbox_enqueue_draft(idem_key, "meta_comment", row["autor"], payload, priority=3)
    if enq:
        with hc.get_conn() as conn:
            conn.execute(
                "UPDATE fb_comments SET status='DRAFTED', draft_reply=?, model_used=? WHERE comment_hash=?",
                (reply_text, model_used, comment_hash),
            )
            conn.commit()
    return {
        "ok": True,
        "drafted": enq,
        "idempotency_key": idem_key,
        "comment_hash": comment_hash,
        "author": row["autor"],
        "action": chosen_action,
        "reply_text": reply_text,
        "model_used": model_used,
    }


def execute_comment_action(comment_hash: str, action: str, custom_reply: str = "", dry_run: bool = False) -> dict[str, Any]:
    hc.init_db()
    with hc.get_conn() as conn:
        row = conn.execute(
            """SELECT c.*, p.post_title, p.post_full_text, p.post_topic FROM fb_comments c
               LEFT JOIN fb_posts p ON p.post_hash = c.post_hash
               WHERE c.comment_hash = ?""",
            (comment_hash,),
        ).fetchone()
    if not row:
        return {"ok": False, "error": "comment_not_found"}

    now_iso = hc.now_lima_iso()
    if action == "skip":
        with hc.get_conn() as conn:
            conn.execute("UPDATE fb_comments SET status='SKIPPED', processed_at=? WHERE comment_hash=?", (now_iso, comment_hash))
            conn.execute("INSERT INTO fb_comment_actions(comment_hash, autor, action_type, created_at) VALUES(?,?,?,?)", (comment_hash, row["autor"], "SKIP", now_iso))
            conn.commit()
        return {"ok": True, "action": "skip", "comment_hash": comment_hash}

    cfg = json.loads(CFG_PATH.read_text(encoding="utf-8")) if CFG_PATH.exists() else {}
    if cfg.get("arquitectura_v4", True) and action in ("react", "reply"):
        import meta_browser_actor as mba

        dres = draft_comment_to_outbox(comment_hash, action=action, custom_reply=custom_reply)
        if not dres.get("ok"):
            return dres
        actor_res = mba.drain_outbox_batch(max_items=1, dry_run=dry_run)
        proc = (actor_res.get("processed") or [{}])[0]
        ok = proc.get("status") == "SENT" or dry_run
        return {
            "ok": ok,
            "action": dres["action"],
            "status": ("REACTED" if dres["action"] == "react" else "REPLIED") if ok else proc.get("status", "RETRY_WAIT"),
            "reply_text": dres["reply_text"],
            "model_used": dres["model_used"],
            "actor_v4": proc,
        }

    reply_text = custom_reply.strip()
    model_used = "manual"
    tokens_used = 0
    post_ctx = f"{row['post_title'] or ''} ({row['post_topic'] or 'GENERAL'}) — {(row['post_full_text'] or '')[:220]}"
    if action == "reply" and not reply_text:
        reply_text, model_used, tokens_used = generate_natural_comment_reply(
            post_ctx, row["autor"], row["texto"], row["intent_type"]
        )

    cmd = [sys.executable, SEND_SCRIPT, "--action", action, "--author", row["autor"], "--comment-hash", comment_hash]
    if row["post_title"]:
        cmd += ["--post-title", str(row["post_title"])[:80]]
    if row["like_ref"]:
        cmd += ["--like-ref", row["like_ref"]]
    if action == "reply":
        cmd += ["--reply-text", reply_text]
        if row["reply_ref"]:
            cmd += ["--reply-button-ref", row["reply_ref"]]
    if dry_run:
        cmd.append("--dry-run")

    idem_key = hc.make_idempotency_key("meta_comment", row["autor"], f"{comment_hash}:{action}")
    if not dry_run:
        if not hc.outbox_begin(idem_key, "meta_comment", row["autor"], {"comment_hash": comment_hash, "action": action, "messages": [reply_text or f"[{action}]"]}):
            return {"ok": True, "action": action, "status": "ALREADY_SENT", "reply_text": reply_text, "model_used": model_used}

    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=95)
        ok = res.returncode == 0
        out_tail = (res.stdout or "")[-200:]
        err_tail = (res.stderr or "")[-200:]
    except subprocess.TimeoutExpired:
        ok = False
        out_tail = ""
        err_tail = "timeout_95s"
        hc.record_event("fb_comments", f"timeout_{action}", row["autor"], "failed", {"comment_hash": comment_hash})

    new_status = ("REACTED" if action == "react" else "REPLIED") if ok else "PENDING"
    if ok and not dry_run:
        hc.outbox_mark(idem_key, "SENT")
        with hc.get_conn() as conn:
            conn.execute(
                "UPDATE fb_comments SET status=?, draft_reply=?, model_used=?, reaction_sent=?, processed_at=? WHERE comment_hash=?",
                (new_status, reply_text, model_used, "Me gusta", now_iso, comment_hash),
            )
            conn.execute(
                "INSERT INTO fb_comment_actions(comment_hash, autor, action_type, reaction_kind, reply_text, model_used, tokens_used, created_at) VALUES(?,?,?,?,?,?,?,?)",
                (comment_hash, row["autor"], action.upper(), "Me gusta", reply_text, model_used, tokens_used, now_iso),
            )
            conn.commit()
        hc.append_agent_log("fb_comments", f"comment_{action}", row["autor"], "OK", {"model": model_used, "tokens": tokens_used})
    elif not ok and not dry_run:
        hc.outbox_mark(idem_key, "FAILED", error=err_tail or out_tail, error_code="COMMENT_SEND_FAILED")
        hc.record_event("fb_comments", f"comment_{action}_failed", row["autor"], "failed", {"err": err_tail or out_tail})
    return {"ok": ok, "action": action, "status": new_status, "reply_text": reply_text, "model_used": model_used, "stdout": out_tail, "stderr": err_tail}


def main() -> int:
    parser = argparse.ArgumentParser(description="Motor de Comentarios y Reacciones FB/IG con Goteo Gradual")
    parser.add_argument("--sync", action="store_true", help="Sincroniza leads_memoria.json -> SQLite fb_posts/fb_comments")
    parser.add_argument("--drip-step", action="store_true", help="Ejecuta como máximo 1 acción respetando modo y cuota de goteo gradual (4-6/h)")
    parser.add_argument("--drain-batch", type=int, default=0, help="Atiende hasta N comentarios pendientes con pausa humana aleatoria entre cada uno (respetando kill-switch pausado)")
    parser.add_argument("--force", action="store_true", help="Fuerza 1 paso inmediato desde el panel o CLI ignorando horario/pausa")
    parser.add_argument("--action", choices=["react", "reply", "skip"], default="")
    parser.add_argument("--comment-hash", default="")
    parser.add_argument("--custom-reply", default="")
    parser.add_argument("--evaluate-posts", type=int, default=0, help="Analiza N publicaciones como equipo de Marketing + Asistentes y decide react vs reply solo si es necesario")
    parser.add_argument("--execute-evaluated", action="store_true", help="Ejecuta las decisiones de --evaluate-posts (usa --dry-run para simular sin navegador)")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    cfg = json.loads(CFG_PATH.read_text(encoding="utf-8")) if CFG_PATH.exists() else {}
    if args.evaluate_posts > 0:
        rep = evaluate_top_posts_marketing(limit_posts=args.evaluate_posts, execute=args.execute_evaluated, dry_run=args.dry_run)
        print(json.dumps(rep, ensure_ascii=False, indent=2))
        return 0
    if args.sync:
        print(json.dumps({"ok": True, "synced": sync_comments_to_db()}, ensure_ascii=False))
        return 0

    if args.action and args.comment_hash:
        print(json.dumps(execute_comment_action(args.comment_hash, args.action, args.custom_reply, dry_run=args.dry_run), ensure_ascii=False))
        return 0

    if args.drain_batch > 0:
        import time
        sync_comments_to_db()
        done = []
        for idx in range(args.drain_batch):
            live_cfg = json.loads(CFG_PATH.read_text(encoding="utf-8")) if CFG_PATH.exists() else {}
            if str(live_cfg.get("modo", "")).lower() == "pausado" or str(live_cfg.get("comentarios_config", {}).get("modo", "")).lower() == "pausado":
                done.append({"stopped_by_kill_switch": True, "at_step": idx})
                break
            with hc.get_conn() as conn:
                row = conn.execute(
                    """SELECT c.*, p.post_title, p.post_full_text, p.post_topic FROM fb_comments c
                       LEFT JOIN fb_posts p ON p.post_hash = c.post_hash
                       WHERE c.status='PENDING' AND COALESCE(c.page_already_replied, 0)=0
                       ORDER BY c.created_at ASC LIMIT 1"""
                ).fetchone()
            if not row:
                break
            strat = analyze_post_marketing_strategy(dict(row))
            dec = decide_comment_marketing_action(strat, dict(row))
            chosen_action = dec["action"] if dec["action"] in ("react", "reply") else "skip"
            done.append(execute_comment_action(row["comment_hash"], chosen_action, dry_run=args.dry_run))
            if idx < args.drain_batch - 1:
                time.sleep(random.uniform(12.0, 28.0))
        print(json.dumps({"ok": True, "processed": len(done), "items": done}, ensure_ascii=False))
        return 0

    if args.drip_step:
        sync_comments_to_db()
        allowed, reason, done_h, max_h = check_drip_quota(cfg, force_step=args.force)
        if not allowed:
            print(json.dumps({"ok": True, "skipped": True, "reason": reason, "done_hour": done_h, "max_hour": max_h}, ensure_ascii=False))
            return 0
        with hc.get_conn() as conn:
            row = conn.execute(
                """SELECT c.*, p.post_title, p.post_full_text, p.post_topic FROM fb_comments c
                   LEFT JOIN fb_posts p ON p.post_hash = c.post_hash
                   WHERE c.status='PENDING' AND COALESCE(c.page_already_replied, 0)=0
                   ORDER BY c.created_at ASC LIMIT 1"""
            ).fetchone()
        if not row:
            print(json.dumps({"ok": True, "skipped": True, "reason": "no_pending_comments"}, ensure_ascii=False))
            return 0
        strat = analyze_post_marketing_strategy(dict(row))
        dec = decide_comment_marketing_action(strat, dict(row))
        chosen_action = dec["action"] if dec["action"] in ("react", "reply") else "skip"
        out = execute_comment_action(row["comment_hash"], chosen_action, dry_run=args.dry_run)
        print(json.dumps(out, ensure_ascii=False))
        return 0

    parser.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
