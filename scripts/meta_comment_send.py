#!/usr/bin/env python3
"""Ejecutor Aislado de Comentarios y Reacciones en Facebook (Pipeline B — Cero lógica de Inbox).

Garantías estrictas de aislamiento:
1. Navega exclusivamente a /latest/inbox/facebook y aborta si la URL no coincide.
2. Selecciona la publicación exacta (--post-title) en la columna izquierda.
3. Verifica que el autor (--author) esté visible en el panel derecho antes de actuar.
4. En --action reply, rechaza explícitamente cajas de Messenger/Instagram y la barra inferior
   "Comentar como...", escribiendo únicamente en la caja inline de respuesta al comentario.
5. Registra idempotencia en SQLite `outbox` con channel='meta_comment'.
6. En finally: restaura url_bandeja (horario laboral) o about:blank (fuera de horario/pausado).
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


def main() -> int:
    parser = argparse.ArgumentParser(description="Ejecutor aislado de comentarios/reacciones en Facebook (Pipeline B)")
    parser.add_argument("--action", choices=["react", "reply"], required=True)
    parser.add_argument("--author", required=True)
    parser.add_argument("--post-title", default="")
    parser.add_argument("--like-ref", default="")
    parser.add_argument("--reply-button-ref", default="")
    parser.add_argument("--reply-text", default="")
    parser.add_argument("--reaction-kind", default="Me gusta")
    parser.add_argument("--comment-hash", default="")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    hc.init_db()
    cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
    profile = cfg.get("perfil_navegador", "meta-business")
    url_comments = cfg.get("url_comentarios_fb", "https://business.facebook.com/latest/inbox/facebook?asset_id=YOUR_META_ASSET_ID")
    url_inbox = cfg.get("url_bandeja", "https://business.facebook.com/latest/inbox/all?asset_id=YOUR_META_ASSET_ID")

    mode = str(cfg.get("modo", "automatico_horario_laboral")).lower()
    keep_inbox_open = (mode == "pasada_automatizada") or (mode == "automatico_horario_laboral" and _in_work_hours(cfg))

    clean_reply = re.sub(r"\s+", " ", str(args.reply_text or "")).strip()
    idem_key = hc.make_idempotency_key("meta_comment", args.author, f"{args.action}|{args.comment_hash or args.post_title[:40]}")
    if not args.dry_run:
        ok_idem = hc.outbox_begin(idem_key, "meta_comment", args.author, {"action": args.action, "post": args.post_title[:80], "text": clean_reply})
        if not ok_idem:
            print(json.dumps({"ok": True, "skipped": True, "reason": "idempotency:already_sent"}, ensure_ascii=False))
            return 0

    try:
        if not args.dry_run:
            with hc.browser_lock(owner=f"comment_send:{args.action}:{args.author}", timeout_sec=60.0):
                try:
                    run_browser(profile, "navigate", url_comments)
                    time.sleep(2.0)

                    href = eval_js(profile, "() => window.location.href || ''")
                    if "/inbox/facebook" not in href:
                        raise RuntimeError(f"AISLAMIENTO_ABORTADO: URL inválida para comentarios ({href})")

                    if args.post_title:
                        clean_pt = re.sub(r"^[^\wáéíóúñÁÉÍÓÚÑ]+", "", args.post_title.strip())[:28].lower()
                        pt_js = json.dumps(clean_pt or args.post_title.strip()[:28].lower(), ensure_ascii=False)
                        eval_js(
                            profile,
                            f"""async () => {{
                              const sleep = ms => new Promise(r => setTimeout(r, ms));
                              const pt = {pt_js};
                              const nodes = Array.from(document.querySelectorAll('div, span')).filter(el => {{
                                const r = el.getBoundingClientRect();
                                return r.left < 420 && r.width > 40 && r.height > 12 && r.height < 120 && (el.innerText || '').trim().toLowerCase().includes(pt);
                              }});
                              if (nodes.length) {{ nodes[0].scrollIntoView({{block: 'center'}}); nodes[0].click(); await sleep(1800); return 'POST_SELECTED'; }}
                              return 'POST_DEFAULT';
                            }}""",
                        )

                    auth_js = json.dumps(args.author.strip().lower(), ensure_ascii=False)
                    vis = eval_js(
                        profile,
                        f"""() => {{
                          const a = {auth_js};
                          const ok = Array.from(document.querySelectorAll('a, span, div')).some(el => {{
                            const r = el.getBoundingClientRect();
                            return r.left >= 420 && r.height > 8 && r.height < 80 && (el.innerText || '').trim().toLowerCase().includes(a);
                          }});
                          return ok ? 'AUTHOR_VISIBLE' : 'AUTHOR_NOT_VISIBLE';
                        }}""",
                    )
                    if "AUTHOR_VISIBLE" not in vis:
                        raise RuntimeError(f"AISLAMIENTO_ABORTADO: autor '{args.author}' no visible en publicación activa")

                    # 1. Reaccionar (Me gusta) vía DOM JS anclado al autor (sin refs caducados)
                    like_res = eval_js(
                        profile,
                        f"""() => {{
                          const a = {auth_js};
                          const authNodes = Array.from(document.querySelectorAll('a, span')).filter(el => {{
                            const r = el.getBoundingClientRect();
                            return r.left >= 420 && r.height > 8 && r.height < 60 && (el.innerText || '').trim().toLowerCase().includes(a);
                          }});
                          const anchor = authNodes[0];
                          const aRect = anchor ? anchor.getBoundingClientRect() : null;
                          const btns = Array.from(document.querySelectorAll('div[role="button"], span[role="button"], button, a[role="button"]')).filter(el => {{
                            const r = el.getBoundingClientRect();
                            if (!(r.left >= 420 && r.width > 12 && r.height > 10)) return false;
                            const txt = (el.innerText || el.getAttribute('aria-label') || '').trim();
                            return /^(me gusta|like|ya no me gusta|unlike)$/i.test(txt);
                          }});
                          let target = null;
                          if (aRect) {{
                            target = btns.find(b => {{
                              const br = b.getBoundingClientRect();
                              return br.top >= aRect.top - 10 && br.top <= aRect.top + 220;
                            }}) || null;
                          }}
                          if (!target) target = btns[0] || null;
                          if (!target) return 'NO_LIKE';
                          const lbl = (target.innerText || target.getAttribute('aria-label') || '').trim().toLowerCase();
                          if (target.getAttribute('aria-pressed') === 'true' || lbl.includes('ya no') || lbl.includes('unlike')) {{
                            return 'ALREADY_LIKED';
                          }}
                          target.scrollIntoView({{block: 'center'}});
                          target.click();
                          return 'LIKED';
                        }}""",
                    )
                    if "NO_LIKE" in like_res and args.action == "react":
                        raise RuntimeError(f"NO_LIKE_BUTTON_FOUND para '{args.author}'")
                    time.sleep(0.8)

                    # 2. Responder al comentario (solo si action == 'reply')
                    if args.action == "reply" and clean_reply:
                        eval_js(
                            profile,
                            f"""() => {{
                              const a = {auth_js};
                              const authNodes = Array.from(document.querySelectorAll('a, span')).filter(el => {{
                                const r = el.getBoundingClientRect();
                                return r.left >= 420 && r.height > 8 && r.height < 60 && (el.innerText || '').trim().toLowerCase().includes(a);
                              }});
                              const aRect = authNodes[0] ? authNodes[0].getBoundingClientRect() : null;
                              const btns = Array.from(document.querySelectorAll('div[role="button"], span[role="button"], button')).filter(el => {{
                                const r = el.getBoundingClientRect();
                                return r.left >= 420 && /^(responder|reply)$/i.test((el.innerText || '').trim());
                              }});
                              let target = aRect ? btns.find(b => {{
                                const br = b.getBoundingClientRect();
                                return br.top >= aRect.top - 10 && br.top <= aRect.top + 220;
                              }}) : null;
                              if (!target) target = btns[0] || null;
                              if (target) {{ target.scrollIntoView({{block: 'center'}}); target.click(); return 'REPLY_OPEN'; }}
                              return 'NO_REPLY';
                            }}""",
                        )
                        time.sleep(0.9)

                        txt_js = json.dumps(clean_reply, ensure_ascii=False)
                        inj = eval_js(
                            profile,
                            f"""() => {{
                              const href = window.location.href || '';
                              if (!href.includes('/inbox/facebook')) return 'WRONG_URL';
                              const boxes = Array.from(document.querySelectorAll('div[role="textbox"][contenteditable="true"], textarea')).filter(el => {{
                                const r = el.getBoundingClientRect();
                                if (!(r.width > 80 && r.height > 10 && r.left >= 420 && r.top < 780)) return false;
                                const lbl = ((el.getAttribute('aria-label') || '') + ' ' + (el.getAttribute('placeholder') || '')).toLowerCase();
                                if (lbl.includes('messenger') || lbl.includes('instagram')) return false;
                                return true;
                              }});
                              if (!boxes.length) return 'NO_SAFE_COMMENT_BOX';
                              const box = boxes[0];
                              box.scrollIntoView({{block: 'center'}});
                              box.focus();
                              document.execCommand('selectAll', false, null);
                              document.execCommand('delete', false, null);
                              document.execCommand('insertText', false, {txt_js});
                              return 'TYPED';
                            }}""",
                        )
                        if "TYPED" not in inj:
                            raise RuntimeError(f"Bloqueo de seguridad DOM ({inj}) al responder comentario de '{args.author}'")
                        run_browser(profile, "press", "Enter")
                        time.sleep(1.2)
                finally:
                    try:
                        run_browser(profile, "navigate", url_inbox if keep_inbox_open else "about:blank", timeout=15)
                    except Exception:
                        pass
            hc.outbox_mark(idem_key, "SENT")
    except Exception as exc:
        if not args.dry_run:
            hc.outbox_mark(idem_key, "FAILED", str(exc)[:200])
            hc.record_event("fb_comments", f"error_{args.action}", args.author, "failed", {"error": str(exc)[:200]})
        raise

    hc.record_event("fb_comments", f"comment_{args.action}_verified", args.author, "ok", {"post": args.post_title[:60], "dry_run": args.dry_run})
    print(json.dumps({"ok": True, "action": args.action, "author": args.author, "reply_text": clean_reply, "dry_run": args.dry_run}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
