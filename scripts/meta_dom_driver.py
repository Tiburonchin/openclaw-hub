#!/usr/bin/env python3
"""Driver DOM Semántico v4 para Meta Business Suite (Inbox Messenger/Instagram + Comentarios FB).

Reemplaza coordenadas rígidas (r.left >= 480, 4 scrolls fijos) por:
1. Proporciones adaptativas basadas en window.innerWidth / window.innerHeight (viewport 1920x1080).
2. Localización en 3 niveles para hilos de Inbox:
   - Nivel 1: Scroll adaptativo en la lista izquierda (hasta 10 pasos).
   - Nivel 2: Buscador React con InputEvent + selección explícita del resultado.
   - Nivel 3: Filtro "No leídos" como último recurso.
3. Verificación semántica de cabecera por roles ARIA ([role="main"], h1/h2/h3/span en zona superior derecha).
4. Inyección React/Lexical con InputEvent + polling de verificación de burbuja + fallback al botón Enviar.
"""

from __future__ import annotations
import os

import json
import re
import subprocess
import time
from typing import Any

OPENCLAW_BIN = os.path.join(os.path.expanduser("~"), ".local/bin/openclaw")


def run_browser(profile: str, *args: str, timeout: int = 45) -> str:
    cmd = [OPENCLAW_BIN, "browser", "--browser-profile", profile, *args]
    subcmd = args[0] if args else "cmd"
    last_err = ""
    for attempt in range(2):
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
        if attempt == 0 and any(
            k in err for k in ("TimeoutError", "Timeout", "GatewayClientRequestError", "Execution context was destroyed", "Target closed")
        ):
            time.sleep(1.2)
            continue
        break
    # Nunca volcar el cuerpo JS completo en el mensaje de error (evita falsos positivos en classify_dom_error)
    raise RuntimeError(f"openclaw browser {subcmd} failed: {last_err[:500]}")


def eval_js(profile: str, fn: str, timeout: int = 35) -> str:
    return run_browser(profile, "evaluate", "--fn", fn, timeout=timeout)


def ensure_max_viewport(profile: str, cfg: dict[str, Any]) -> tuple[int, int]:
    """Asegura el viewport máximo configurado (1920x1080 por defecto) en el navegador Meta."""
    vp = cfg.get("viewport") or {}
    width = int(vp.get("width", 1920))
    height = int(vp.get("height", 1080))
    try:
        run_browser(profile, "resize", str(width), str(height), timeout=15)
    except Exception:
        pass
    return width, height


def ensure_and_focus_tab(profile: str, url_substr: str, default_url: str, cdp_port: int = 18801) -> str:
    """Cambia el foco a una pestaña persistente vía CDP (/json/list + /json/activate/<id>) sin recargar el DOM.
    Si la pestaña no existe todavía, navega a `default_url` como fallback seguro.
    """
    import urllib.request

    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{cdp_port}/json/list", timeout=1.5) as resp:
            targets = json.loads(resp.read().decode("utf-8"))
        for t in targets:
            if t.get("type") == "page" and url_substr in str(t.get("url") or ""):
                tid = t.get("id")
                if tid:
                    with urllib.request.urlopen(f"http://127.0.0.1:{cdp_port}/json/activate/{tid}", timeout=1.5):
                        pass
                    return "TAB_FOCUSED_NO_RELOAD"
    except Exception:
        pass
    run_browser(profile, "navigate", default_url)
    time.sleep(1.6)
    return "TAB_NAVIGATED_FALLBACK"


def build_open_and_verify_inbox_js(contact_name: str, want_tab: str, max_scroll_steps: int = 10) -> str:
    """Genera el JS asíncrono de localización en 3 niveles y verificación semántica de cabecera."""
    cname_js = json.dumps(contact_name.strip().lower(), ensure_ascii=False)
    want_tab_js = json.dumps(want_tab, ensure_ascii=False)
    return f"""async () => {{
      const sleep = ms => new Promise(r => setTimeout(r, ms));
      const norm = s => (s || '').trim().toLowerCase().replace(/\\s+/g, ' ');
      const target = norm({cname_js});
      const wantTab = {want_tab_js};
      const vw = window.innerWidth || 1920;
      const vh = window.innerHeight || 1080;
      const listMaxRight = Math.max(460, Math.floor(vw * 0.36));
      const mainMinLeft = Math.max(320, Math.floor(vw * 0.22));
      const hdrMaxTop = Math.max(220, Math.floor(vh * 0.26));

      const verifyHeader = () => {{
        const mainRoot = document.querySelector('[role="main"]') || document.body;
        const hdrNodes = Array.from(mainRoot.querySelectorAll('h1, h2, h3, [role="heading"], span, a, div'));
        return hdrNodes.some(el => {{
          const r = el.getBoundingClientRect();
          if (!(r.left >= mainMinLeft && r.top >= 0 && r.top < hdrMaxTop && r.width > 20 && r.height > 8)) return false;
          const t = norm(el.innerText);
          return t === target || (t.includes(target) && t.length <= target.length + 28);
        }});
      }};

      if (verifyHeader()) return 'OPEN_VERIFIED';

      const findAndClick = () => {{
        const nodes = Array.from(document.querySelectorAll('[role="row"], [role="listitem"], [role="option"], div, span'));
        const m = nodes.find(el => {{
          const r = el.getBoundingClientRect();
          if (!(r.left < listMaxRight && r.width > 24 && r.height > 10 && r.top > 60)) return false;
          const t = norm(el.innerText);
          return t === target || (t.includes(target) && t.length < target.length + 22);
        }});
        if (m) {{
          m.scrollIntoView({{block: 'center'}});
          m.click();
          return true;
        }}
        return false;
      }};

      const tabs = Array.from(document.querySelectorAll('a, [role="tab"], div[role="button"]'));
      const tabEl = tabs.find(el => (el.innerText || '').trim() === wantTab || (el.innerText || '').includes(wantTab));
      if (tabEl) {{ tabEl.click(); await sleep(750); }}

      const scroller = Array.from(document.querySelectorAll('div')).find(el => {{
        const r = el.getBoundingClientRect();
        return r.left < listMaxRight && r.height > 260 && el.scrollHeight > el.clientHeight + 40;
      }});
      if (scroller) {{ scroller.scrollTop = 0; await sleep(250); }}

      let opened = findAndClick();
      if (!opened && scroller) {{
        for (let i = 0; i < {int(max_scroll_steps)}; i++) {{
          const prev = scroller.scrollTop;
          scroller.scrollTop += 480;
          await sleep(420);
          if (findAndClick()) {{ opened = true; break; }}
          if (scroller.scrollTop === prev) break;
        }}
      }}

      if (!opened) {{
        const searchInp = Array.from(document.querySelectorAll(
          'input[placeholder*="Buscar"], input[aria-label*="Buscar"], input[placeholder*="Search"], input[type="search"]'
        )).find(el => el.getBoundingClientRect().left < listMaxRight);
        if (searchInp) {{
          searchInp.focus();
          const setter = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value').set;
          setter.call(searchInp, target);
          searchInp.dispatchEvent(new InputEvent('input', {{ bubbles: true, data: target, inputType: 'insertText' }}));
          searchInp.dispatchEvent(new KeyboardEvent('keydown', {{ key: 'Enter', bubbles: true }}));
          await sleep(1200);
          opened = findAndClick();
          if (opened) {{
            setter.call(searchInp, '');
            searchInp.dispatchEvent(new InputEvent('input', {{ bubbles: true, data: '', inputType: 'deleteContentBackward' }}));
          }}
        }}
      }}

      if (!opened) {{
        const b = Array.from(document.querySelectorAll('button, [role="button"]')).find(e => /^(no le[ií]dos|unread)$/i.test((e.innerText || '').trim()));
        if (b) {{ b.click(); await sleep(950); }}
        opened = findAndClick();
      }}

      if (!opened) return 'NOT_FOUND';
      for (let i = 0; i < 4; i++) {{
        await sleep(320);
        if (verifyHeader()) return 'OPEN_VERIFIED';
      }}
      return 'HEADER_MISMATCH';
    }}"""


def build_inject_message_js(mode: str, clean_text: str) -> str:
    """Genera el JS asíncrono de inyección segura en caja de texto (Inbox o Comentario) para Lexical/React sin duplicar texto."""
    mode_js = json.dumps(mode)
    txt_js = json.dumps(clean_text, ensure_ascii=False)
    return f"""async () => {{
      const sleep = ms => new Promise(r => setTimeout(r, ms));
      const norm = s => (s || '').replace(/\\s+/g, ' ').trim();
      const mode = {mode_js};
      const targetText = {txt_js};
      const targetNorm = norm(targetText);
      const href = window.location.href || '';
      if (mode === 'comment' && !href.includes('/inbox/facebook') && !href.includes('/inbox/instagram')) {{
        return 'WRONG_URL_FOR_COMMENT';
      }}
      if (mode === 'inbox' && (href.includes('/inbox/facebook') || href.includes('/inbox/instagram?'))) {{
        return 'WRONG_URL_FOR_INBOX';
      }}
      const vw = window.innerWidth || 1920;
      const vh = window.innerHeight || 1080;
      const minLeft = Math.max(300, Math.floor(vw * 0.22));
      const maxCommentTop = Math.floor(vh * 0.88);
      const boxes = Array.from(document.querySelectorAll('div[role="textbox"][contenteditable="true"], textarea')).filter(el => {{
        const r = el.getBoundingClientRect();
        if (!(r.width > 80 && r.height > 10 && r.left >= minLeft)) return false;
        const lbl = ((el.getAttribute('aria-label') || '') + ' ' + (el.getAttribute('placeholder') || '') + ' ' + (el.innerText || '')).toLowerCase();
        if (mode === 'comment') {{
          if (lbl.includes('messenger') || lbl.includes('instagram')) return false;
          return r.top < maxCommentTop;
        }}
        if (lbl.includes('comentar como') || lbl.includes('responder como')) return false;
        return true;
      }});
      if (!boxes.length) return 'NO_SAFE_BOX';
      const box = mode === 'comment' ? boxes[0] : boxes[boxes.length - 1];
      const readBox = () => norm(box.value !== undefined ? box.value : (box.innerText || box.textContent || ''));
      const clearBox = async () => {{
        box.focus();
        if (box.value !== undefined) {{
          box.value = '';
          box.dispatchEvent(new Event('input', {{ bubbles: true }}));
        }} else {{
          document.execCommand('selectAll', false, null);
          document.execCommand('delete', false, null);
        }}
        await sleep(60);
      }};

      box.scrollIntoView({{block: 'center'}});
      await clearBox();

      // Inserción primaria única: esperar a que Lexical/React reconcilie el DOM antes de leer.
      if (box.value !== undefined) {{
        const proto = Object.getOwnPropertyDescriptor(window.HTMLTextAreaElement.prototype, 'value');
        if (proto && proto.set) proto.set.call(box, targetText);
        else box.value = targetText;
        box.dispatchEvent(new Event('input', {{ bubbles: true }}));
      }} else {{
        document.execCommand('insertText', false, targetText);
      }}
      await sleep(120);

      let currentTxt = readBox();
      // Fallback SOLO si realmente quedó vacío tras el tick de reconciliación.
      if (!currentTxt) {{
        box.focus();
        box.dispatchEvent(new InputEvent('beforeinput', {{ bubbles: true, cancelable: true, data: targetText, inputType: 'insertText' }}));
        await sleep(120);
        currentTxt = readBox();
      }}

      // Guardia anti-duplicación: si Lexical/DOM concatenó el texto dos veces, limpiar y reintentar vía DataTransfer/paste único.
      if (currentTxt && targetNorm && currentTxt.length > Math.floor(targetNorm.length * 1.35)) {{
        await clearBox();
        try {{
          const dt = new DataTransfer();
          dt.setData('text/plain', targetText);
          box.dispatchEvent(new ClipboardEvent('paste', {{ bubbles: true, cancelable: true, clipboardData: dt }}));
        }} catch (_) {{
          document.execCommand('insertText', false, targetText);
        }}
        await sleep(120);
        currentTxt = readBox();
      }}

      if (!currentTxt) return 'EMPTY_AFTER_INJECT';
      if (targetNorm && currentTxt.length > Math.floor(targetNorm.length * 1.35)) {{
        await clearBox();
        return 'DUPLICATE_TEXT_ABORTED';
      }}
      return 'TYPED';
    }}"""


def build_verify_and_send_js(clean_text: str) -> str:
    """Genera el JS de polling de burbuja + fallback al botón Enviar/Send (soporta texto y enlaces solitarios con preview)."""
    clean_norm = re.sub(r"\s+", " ", clean_text).strip()
    is_url = bool(re.match(r"^https?://\S+$", clean_norm, flags=re.IGNORECASE))
    probes: list[str] = [clean_norm[:32].lower()]
    if is_url:
        stripped = re.sub(r"^https?://(www\.)?", "", clean_norm, flags=re.IGNORECASE).rstrip("/").lower()
        host = stripped.split("/", 1)[0]
        if stripped:
            probes.append(stripped[:36])
        if host:
            probes.append(host)
    probes_js = json.dumps(list(dict.fromkeys(p for p in probes if p)), ensure_ascii=False)
    is_url_js = "true" if is_url else "false"
    return f"""async () => {{
      const sleep = ms => new Promise(r => setTimeout(r, ms));
      const probes = {probes_js};
      const isUrl = {is_url_js};
      const norm = s => (s || '').replace(/\\s+/g, ' ').trim().toLowerCase();
      const vw = window.innerWidth || 1920;
      const vh = window.innerHeight || 1080;
      const minBubbleLeft = Math.max(320, Math.floor(vw * 0.24));
      const maxBubbleTop = Math.floor(vh * 0.90);
      const check = () => Array.from(document.querySelectorAll('div, span, a')).some(el => {{
        const r = el.getBoundingClientRect();
        if (!(r.left >= minBubbleLeft && r.top > 80 && r.top < maxBubbleTop)) return false;
        const txt = norm(el.innerText);
        const href = isUrl ? norm(el.getAttribute && el.getAttribute('href')) : '';
        return probes.some(p => txt.includes(p) || (href && href.includes(p)));
      }});
      for (let i = 0; i < 4; i++) {{
        await sleep(320);
        if (check()) return 'BUBBLE_VERIFIED';
      }}
      const btns = Array.from(document.querySelectorAll('[aria-label="Enviar"], [aria-label="Send"], [aria-label="Presiona Enter para enviar"], button[type="submit"]')).filter(el => el.getBoundingClientRect().left >= minBubbleLeft);
      if (btns.length) {{
        btns[btns.length - 1].click();
        for (let i = 0; i < 4; i++) {{
          await sleep(360);
          if (check()) return 'BUBBLE_VERIFIED';
        }}
      }}
      return check() ? 'BUBBLE_VERIFIED' : 'BUBBLE_NOT_SEEN';
    }}"""


def build_select_fb_post_js(post_title: str, max_scroll_steps: int = 8) -> str:
    """Selecciona la publicación de Facebook en /latest/inbox/facebook con scroll adaptativo."""
    clean_pt = re.sub(r"^[^\wáéíóúñÁÉÍÓÚÑ]+", "", (post_title or "").strip())[:32].lower()
    pt_js = json.dumps(clean_pt or (post_title or "").strip()[:32].lower(), ensure_ascii=False)
    return f"""async () => {{
      const sleep = ms => new Promise(r => setTimeout(r, ms));
      const pt = {pt_js};
      if (!pt) return 'POST_DEFAULT';
      const vw = window.innerWidth || 1920;
      const listMaxRight = Math.max(440, Math.floor(vw * 0.36));
      const findPost = () => {{
        const nodes = Array.from(document.querySelectorAll('[role="row"], [role="listitem"], div, span')).filter(el => {{
          const r = el.getBoundingClientRect();
          return r.left < listMaxRight && r.width > 40 && r.height > 12 && r.height < 140 && (el.innerText || '').trim().toLowerCase().includes(pt);
        }});
        if (nodes.length) {{
          nodes[0].scrollIntoView({{block: 'center'}});
          nodes[0].click();
          return true;
        }}
        return false;
      }};
      if (findPost()) {{ await sleep(1500); return 'POST_SELECTED'; }}
      const scroller = Array.from(document.querySelectorAll('div')).find(el => {{
        const r = el.getBoundingClientRect();
        return r.left < listMaxRight && r.height > 250 && el.scrollHeight > el.clientHeight + 40;
      }});
      if (scroller) {{
        scroller.scrollTop = 0;
        await sleep(250);
        for (let i = 0; i < {int(max_scroll_steps)}; i++) {{
          if (findPost()) {{ await sleep(1500); return 'POST_SELECTED'; }}
          const prev = scroller.scrollTop;
          scroller.scrollTop += 420;
          await sleep(380);
          if (scroller.scrollTop === prev) break;
        }}
      }}
      return 'POST_DEFAULT';
    }}"""


def build_locate_and_react_comment_js(author: str, open_reply: bool = False, max_scroll_steps: int = 8) -> str:
    """Localiza el comentario del autor en el panel derecho (con scroll adaptativo), da 'Me gusta' y opcionalmente abre 'Responder'."""
    auth_js = json.dumps((author or "").strip().lower(), ensure_ascii=False)
    open_js = "true" if open_reply else "false"
    return f"""async () => {{
      const sleep = ms => new Promise(r => setTimeout(r, ms));
      const a = {auth_js};
      const wantReply = {open_js};
      const vw = window.innerWidth || 1920;
      const mainMinLeft = Math.max(360, Math.floor(vw * 0.22));

      const findAuthorNode = () => {{
        const nodes = Array.from(document.querySelectorAll('a, span, div')).filter(el => {{
          const r = el.getBoundingClientRect();
          return r.left >= mainMinLeft && r.height > 8 && r.height < 75 && (el.innerText || '').trim().toLowerCase().includes(a);
        }});
        return nodes[0] || null;
      }};

      let anchor = findAuthorNode();
      if (!anchor) {{
        const rightScroller = Array.from(document.querySelectorAll('div')).find(el => {{
          const r = el.getBoundingClientRect();
          return r.left >= mainMinLeft && r.height > 260 && el.scrollHeight > el.clientHeight + 40;
        }});
        if (rightScroller) {{
          rightScroller.scrollTop = 0;
          await sleep(250);
          for (let i = 0; i < {int(max_scroll_steps)}; i++) {{
            anchor = findAuthorNode();
            if (anchor) break;
            const prev = rightScroller.scrollTop;
            rightScroller.scrollTop += 420;
            await sleep(350);
            if (rightScroller.scrollTop === prev) break;
          }}
        }}
      }}
      if (!anchor) return 'AUTHOR_NOT_VISIBLE';
      anchor.scrollIntoView({{block: 'center'}});
      await sleep(300);
      const aRect = anchor.getBoundingClientRect();

      const likeBtns = Array.from(document.querySelectorAll('div[role="button"], span[role="button"], button, a[role="button"]')).filter(el => {{
        const r = el.getBoundingClientRect();
        if (!(r.left >= mainMinLeft && r.width > 12 && r.height > 10)) return false;
        const txt = (el.innerText || el.getAttribute('aria-label') || '').trim();
        return /^(me gusta|like|ya no me gusta|unlike)$/i.test(txt);
      }});
      let likeTarget = likeBtns.find(b => {{
        const br = b.getBoundingClientRect();
        return br.top >= aRect.top - 15 && br.top <= aRect.top + 250;
      }}) || likeBtns[0] || null;

      let likeStatus = 'NO_LIKE';
      if (likeTarget) {{
        const lbl = (likeTarget.innerText || likeTarget.getAttribute('aria-label') || '').trim().toLowerCase();
        if (likeTarget.getAttribute('aria-pressed') === 'true' || lbl.includes('ya no') || lbl.includes('unlike')) {{
          likeStatus = 'ALREADY_LIKED';
        }} else {{
          likeTarget.click();
          likeStatus = 'LIKED';
          await sleep(500);
        }}
      }}

      if (!wantReply) return 'AUTHOR_VISIBLE|' + likeStatus;

      const replyBtns = Array.from(document.querySelectorAll('div[role="button"], span[role="button"], button')).filter(el => {{
        const r = el.getBoundingClientRect();
        if (!(r.left >= mainMinLeft && r.width > 12 && r.height > 10)) return false;
        const txt = (el.innerText || el.getAttribute('aria-label') || '').trim();
        return /^(responder|reply)$/i.test(txt);
      }});
      const replyTarget = replyBtns.find(b => {{
        const br = b.getBoundingClientRect();
        return br.top >= aRect.top - 15 && br.top <= aRect.top + 250;
      }}) || replyBtns[0] || null;
      if (replyTarget) {{
        replyTarget.click();
        await sleep(600);
        return 'AUTHOR_VISIBLE|' + likeStatus + '|REPLY_OPEN';
      }}
      return 'AUTHOR_VISIBLE|' + likeStatus + '|NO_REPLY_BTN';
    }}"""


def build_install_mutation_observer_js() -> str:
    """Inyecta un MutationObserver liviano en la pestaña abierta de Meta Business Suite (0 recargas, alerta en <1s)."""
    return """() => {
      if (window.__ocObserverInstalled) return 'ALREADY_INSTALLED';
      window.__ocDomDirty = false;
      window.__ocDomMutations = 0;
      const vw = window.innerWidth || 1920;
      const listMaxRight = Math.max(460, Math.floor(vw * 0.38));
      const targetRoot = Array.from(document.querySelectorAll('div')).find(el => {
        const r = el.getBoundingClientRect();
        return r.left < listMaxRight && r.height > 260 && el.scrollHeight > el.clientHeight + 30;
      }) || document.body;
      const obs = new MutationObserver((muts) => {
        if (muts && muts.length) {
          window.__ocDomDirty = true;
          window.__ocDomMutations = (window.__ocDomMutations || 0) + muts.length;
        }
      });
      obs.observe(targetRoot, { childList: true, subtree: true, characterData: true });
      window.__ocObserverInstalled = true;
      return 'OBSERVER_INSTALLED';
    }"""


def build_check_mutation_dirty_js() -> str:
    """Lee y resetea atómicamente el estado de mutaciones DOM sin recargar la pestaña."""
    return """() => {
      const dirty = Boolean(window.__ocDomDirty);
      const count = Number(window.__ocDomMutations || 0);
      window.__ocDomDirty = false;
      window.__ocDomMutations = 0;
      return JSON.stringify({
        installed: Boolean(window.__ocObserverInstalled),
        dirty,
        mutations: count,
        href: window.location.href || '',
        title: document.title || ''
      });
    }"""
