#!/usr/bin/env python3
"""Escáner Dedicado de Comentarios y Publicaciones FB/IG (Pipeline B — 100% aislado de Inbox).

- Opera exclusivamente en /latest/inbox/facebook bajo browser_lock con tope de tiempo (35s).
- Recorre hasta 8 publicaciones recientes con actividad, extrae el texto completo de la publicación
  (post_full_text), clasifica post_topic, detecta si la página ya respondió (page_already_replied)
  y persiste todo directamente en openclaw_hub.db (fb_posts + fb_comments).
- En finally: restaura url_bandeja en horario laboral (protegiendo el detector CDP <3s) o estaciona
  en about:blank fuera de horario/pausado.
"""

from __future__ import annotations
import os

import argparse
import datetime as dt
import json
import pathlib
import re
import subprocess
import sys
import time
from typing import Any

HUB = pathlib.Path(os.environ.get("OPENCLAW_HUB_DIR", str(pathlib.Path(__file__).resolve().parent.parent)))
SCRIPTS_DIR = HUB / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import hub_core as hc
from meta_inbox_scan import parse_fb_comments

CFG_PATH = HUB / "config" / "meta_business.json"
OPENCLAW_BIN = os.path.join(os.path.expanduser("~"), ".local/bin/openclaw")


def run_browser(profile: str, *args: str, timeout: int = 25) -> str:
    cmd = [OPENCLAW_BIN, "browser", "--browser-profile", profile, *args]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if res.returncode != 0:
        raise RuntimeError((res.stderr or res.stdout or "browser_error").strip()[:240])
    return res.stdout


def eval_js(profile: str, fn_code: str) -> str:
    return run_browser(profile, "evaluate", "--fn", fn_code, timeout=20)


def _in_work_hours(cfg: dict[str, Any]) -> bool:
    hhmm = dt.datetime.now(hc.LIMA_TZ).strftime("%H:%M")
    for w in cfg.get("horarios_atencion_fluida", [{"inicio": "08:00", "fin": "13:00"}, {"inicio": "15:00", "fin": "17:00"}]):
        if str(w.get("inicio", "08:00")) <= hhmm <= str(w.get("fin", "13:00")):
            return True
    return False


def classify_post_topic(text: str) -> str:
    low = (text or "").lower()
    if any(k in low for k in ("san isidro", "nueva sede", "sede")):
        return "SEDE_SAN_ISIDRO"
    if any(k in low for k in ("aniversario", "año más de vida", "cumpleaños", "feliz día", "logro")):
        return "ANIVERSARIO_LOGRO"
    if any(k in low for k in ("maestr", "doctorad", "especialidad", "admisión", "admision", "inscripc")):
        return "ADMISION_PROGRAMAS"
    if any(k in low for k in ("investigación", "investigacion", "tesis", "ciencia", "innovación")):
        return "INVESTIGACION"
    if any(k in low for k in ("en vivo", "hr fest", "congreso", "evento", "webinar", "seminario")):
        return "EVENTO_ENVIVO"
    return "GENERAL"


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


def _extract_post_context_and_replied(profile: str) -> tuple[str, bool]:
    try:
        raw = eval_js(
            profile,
            """() => {
              const rightTexts = Array.from(document.querySelectorAll('div, span, p'))
                .filter(el => { const r = el.getBoundingClientRect(); return r.left >= 440 && r.top > 70 && r.top < 540 && r.width > 120; })
                .map(el => (el.innerText || '').trim())
                .filter(t => t.length > 25 && t.length < 1200);
              const fullText = rightTexts[0] || '';
              const pageReplied = Array.from(document.querySelectorAll('a, span, div'))
                .some(el => {
                  const r = el.getBoundingClientRect();
                  const t = (el.innerText || '').trim().toLowerCase();
                  return r.left >= 440 && r.top >= 420 && (t === 'escuela de posgrado unac' || t.startsWith('escuela de posgrado unac'));
                });
              return JSON.stringify({fullText: fullText.slice(0, 600), pageReplied});
            }""",
        )
        m = re.search(r"\{.*\}", raw, re.S)
        if m:
            d = json.loads(m.group(0))
            return str(d.get("fullText") or ""), bool(d.get("pageReplied"))
    except Exception:
        pass
    return "", False


def main() -> int:
    parser = argparse.ArgumentParser(description="Escáner dedicado de Comentarios FB/IG (Pipeline B)")
    parser.add_argument("--max-posts", type=int, default=8)
    parser.add_argument("--max-duration-sec", type=int, default=35)
    args = parser.parse_args()

    hc.init_db()
    cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
    profile = cfg.get("perfil_navegador", "meta-business")
    url_comments = cfg.get("url_comentarios_fb", "https://business.facebook.com/latest/inbox/facebook?asset_id=YOUR_META_ASSET_ID")
    url_inbox = cfg.get("url_bandeja", "https://business.facebook.com/latest/inbox/all?asset_id=YOUR_META_ASSET_ID")

    mode = str(cfg.get("modo", "automatico_horario_laboral")).lower()
    keep_inbox_open = (mode == "pasada_automatizada") or (mode == "automatico_horario_laboral" and _in_work_hours(cfg))

    t0 = time.monotonic()
    posts_saved = 0
    comments_new = 0
    comments_seen = 0
    now_iso = hc.now_lima_iso()

    with hc.browser_lock(owner="comments_scan", timeout_sec=45.0):
        try:
            run_browser(profile, "navigate", url_comments)
            time.sleep(1.8)
            snap_main = run_browser(profile, "snapshot", "--limit", "260")
            parsed_main = parse_fb_comments(snap_main)
            posts = parsed_main.get("publicaciones_con_comentarios", [])[: args.max_posts]

            with hc.get_conn() as conn:
                for idx, p in enumerate(posts):
                    if time.monotonic() - t0 > args.max_duration_sec:
                        break
                    title = str(p.get("publicacion") or "").strip()
                    resumen = str(p.get("resumen_comentarios") or "").strip()
                    pref = str(p.get("post_ref") or "").strip()
                    if not title:
                        continue
                    if idx > 0:
                        rlow = resumen.lower()
                        if not pref or "aún no hay comentarios" in rlow or "aun no hay comentarios" in rlow:
                            continue
                        try:
                            run_browser(profile, "click", pref)
                            time.sleep(1.5)
                            snap_p = run_browser(profile, "snapshot", "--limit", "260")
                            comms = parse_fb_comments(snap_p).get("comentarios_post_activo", [])
                        except Exception:
                            continue
                    else:
                        comms = parsed_main.get("comentarios_post_activo", [])

                    full_text, page_replied_post = _extract_post_context_and_replied(profile)
                    topic = classify_post_topic(f"{title} {full_text}")
                    ph = hc.sha256_short(title)
                    conn.execute(
                        """INSERT INTO fb_posts(post_hash, platform, post_ref, post_title, post_full_text, post_topic, resumen_comentarios, fecha, last_seen_at)
                           VALUES(?, 'facebook', ?, ?, ?, ?, ?, ?, ?)
                           ON CONFLICT(post_hash) DO UPDATE SET
                             post_ref=excluded.post_ref,
                             post_full_text=CASE WHEN excluded.post_full_text != '' THEN excluded.post_full_text ELSE fb_posts.post_full_text END,
                             post_topic=excluded.post_topic,
                             resumen_comentarios=excluded.resumen_comentarios,
                             fecha=excluded.fecha,
                             last_seen_at=excluded.last_seen_at""",
                        (ph, pref, title[:240], full_text[:600], topic, resumen[:240], str(p.get("fecha") or ""), now_iso),
                    )
                    posts_saved += 1

                    for c in comms:
                        autor = str(c.get("autor") or "").strip()
                        texto = str(c.get("texto") or "").strip()
                        if not autor or "escuela de posgrado" in autor.lower():
                            continue
                        comments_seen += 1
                        ch = hc.sha256_short(f"{ph}|{autor}|{texto}")
                        intent = classify_comment_intent(texto)
                        status = "ESCALATED" if intent == "QUEJA_ESCALAR" else ("REPLIED" if page_replied_post else "PENDING")
                        cur = conn.execute(
                            """INSERT OR IGNORE INTO fb_comments(
                                 comment_hash, post_hash, autor, texto, intent_type,
                                 like_ref, react_ref, reply_ref, dm_ref, page_already_replied, status, created_at
                               ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                            (
                                ch, ph, autor, texto, intent,
                                str(c.get("like_ref") or ""), str(c.get("react_ref") or ""),
                                str(c.get("reply_ref") or ""), str(c.get("dm_ref") or ""),
                                1 if page_replied_post else 0, status, now_iso,
                            ),
                        )
                        if cur.rowcount > 0:
                            comments_new += 1
                conn.commit()
        finally:
            # Salvaguarda CDP <3s: restaurar bandeja en horario laboral o about:blank fuera de horario
            try:
                run_browser(profile, "navigate", url_inbox if keep_inbox_open else "about:blank", timeout=15)
            except Exception:
                pass

    dur = round(time.monotonic() - t0, 2)
    hc.record_event("fb_comments", "meta_comments_scan", "facebook", "ok", {"posts": posts_saved, "seen": comments_seen, "new": comments_new, "dur_s": dur})
    print(json.dumps({"ok": True, "posts_scanned": posts_saved, "comments_seen": comments_seen, "comments_new": comments_new, "duration_sec": dur}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
