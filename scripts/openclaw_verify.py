#!/usr/bin/env python3
"""Verificador Local Completo (0 tokens) del Ecosistema OpenClaw + Mission Control."""

from __future__ import annotations
import os

import json
import pathlib
import sqlite3
import subprocess
import sys
import urllib.request

HUB = pathlib.Path(os.environ.get("OPENCLAW_HUB_DIR", str(pathlib.Path(__file__).resolve().parent.parent)))
DB_PATH = HUB / "memorias" / "openclaw_hub.db"


def check(name: str, ok: bool, detail: str) -> dict:
    status = "PASS" if ok else "FAIL"
    print(f"[{status}] {name:32s} | {detail}")
    return {"name": name, "ok": ok, "detail": detail}


def main() -> int:
    results = []
    # 1. Procesos activos
    for label, pat in [
        ("Proceso openclaw-gateway", "openclaw-gateway"),
        ("Proceso meta_instant_watcher", "meta_instant_watcher.py"),
        ("Proceso panel/server.py", "openclaw-hub/panel/server.py"),
    ]:
        r = subprocess.run(["pgrep", "-f", pat], capture_output=True, text=True)
        pids = [x for x in r.stdout.split() if x.isdigit()]
        results.append(check(label, bool(pids), f"PIDs={pids}" if pids else "NO ACTIVO"))

    # 2. Endpoints HTTP del Panel
    for ep in ["/api/state", "/api/comments", "/api/services", "/api/full-logs"]:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:18795{ep}", timeout=4) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                extra = ""
                if ep == "/api/state":
                    v = data.get("vitals", {})
                    extra = f"cpu={v.get('cpu_pct')}% ram={v.get('ram_used_gb')}/{v.get('ram_total_gb')}GB hist={len(v.get('history', []))} agents={len(data.get('agent_timings', []))}"
                elif ep == "/api/comments":
                    extra = f"posts={len(data.get('posts', []))} comments={len(data.get('comments', []))} modo={data.get('config', {}).get('modo')}"
                elif ep == "/api/services":
                    extra = f"services={len(data.get('services', []))}"
                elif ep == "/api/full-logs":
                    extra = f"logs={len(data.get('logs', []))}"
                results.append(check(f"HTTP GET {ep}", resp.status == 200, extra))
        except Exception as exc:
            results.append(check(f"HTTP GET {ep}", False, str(exc)[:100]))

    # 3. Tablas SQLite
    try:
        conn = sqlite3.connect(str(DB_PATH))
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        req = {"leads", "outbox", "browser_queue", "events", "model_usage_stats", "fb_posts", "fb_comments", "fb_comment_actions"}
        missing = sorted(req - tables)
        results.append(check("SQLite openclaw_hub.db schema", not missing, "OK (8/8 tablas)" if not missing else f"Faltan: {missing}"))
        conn.close()
    except Exception as exc:
        results.append(check("SQLite openclaw_hub.db schema", False, str(exc)))

    # 4. Dry-run de comentarios (0 tokens)
    r = subprocess.run([sys.executable, str(HUB / "scripts" / "meta_comment_worker.py"), "--sync"], capture_output=True, text=True, timeout=15)
    results.append(check("Comment worker --sync (0 tok)", r.returncode == 0, r.stdout.strip()[:120]))

    passed = sum(1 for x in results if x["ok"])
    print(f"\nRESUMEN VERIFICACION (0 TOKENS): {passed}/{len(results)} PASS")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
