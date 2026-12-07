#!/usr/bin/env python3
"""Núcleo Arquitectónico Armónico de OpenClaw Hub (SQLite WAL + flock + Outbox + Queue + Rate Limit + Cache + RAG 2 Niveles).

Unifica la persistencia y concurrencia para Meta Business Suite y Telegram en 0 tokens LLM:
1. SQLite WAL (`memorias/openclaw_hub.db`): lecturas concurrentes instantáneas (CQRS) y escrituras seguras.
2. `BrowserLock` (`fcntl.flock`): serializa el acceso al navegador headless `meta-business` (puerto 18801)
   para que el vigía, los crons y Telegram nunca choquen ni se pisen las pestañas.
3. `Outbox` + Idempotencia (`idempotency_key = sha256(channel|contact|msg_hash)`): garantiza cero mensajes
   duplicados a clientes y cero alertas perdidas a Telegram.
4. `Rate Limiting` de 2 niveles: tope horario en Meta (`max_respuestas_por_hora`) + cooldown por contacto.
5. `FAQ Cache` + `RAG de 2 Niveles`:
   - Nivel 1 (0 tokens): mapeo exacto de los 68 programas en `catalogo_programas_web.json`.
   - Nivel 2 (SQLite FTS5 `kb.sqlite`): devuelve solo los top-3 fragmentos (~250 tokens máx) con caché TTL.
6. `browser_queue`: cola FIFO persistente para trabajos en segundo plano.
"""

from __future__ import annotations
import os

import contextlib
import datetime as dt
import fcntl
import hashlib
import json
import pathlib
import re
import sqlite3
import time
from typing import Any, Iterator

HUB = pathlib.Path(os.environ.get("OPENCLAW_HUB_DIR", str(pathlib.Path(__file__).resolve().parent.parent)))
DB_PATH = HUB / "memorias" / "openclaw_hub.db"
KB_SQLITE_PATH = pathlib.Path(os.environ.get("OPENCLAW_HOME", str(pathlib.Path.home() / ".openclaw"))) / "knowledge/posgradounac/kb.sqlite"
CATALOG_PATH = HUB / "config" / "catalogo_programas_web.json"
CFG_PATH = HUB / "config" / "meta_business.json"
LOCK_FILE = pathlib.Path("/tmp/openclaw_meta_browser.lock")
LIMA_TZ = dt.timezone(dt.timedelta(hours=-5))


def now_lima_iso() -> str:
    return dt.datetime.now(LIMA_TZ).isoformat(timespec="seconds")


def now_epoch() -> int:
    return int(time.time())


def sha256_short(text: str) -> str:
    return hashlib.sha256(text.strip().lower().encode("utf-8")).hexdigest()[:24]


def norm_key(name: str) -> str:
    return str(name or "").strip().lower()


def get_conn() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(DB_PATH), timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA busy_timeout=15000;")
    conn.execute("PRAGMA wal_autocheckpoint=500;")
    conn.execute("PRAGMA journal_size_limit=1048576;")
    conn.execute("PRAGMA cache_size=-64000;")
    conn.execute("PRAGMA temp_store=MEMORY;")
    return conn


_DB_INITIALIZED = False


def init_db() -> None:
    global _DB_INITIALIZED
    if _DB_INITIALIZED and DB_PATH.exists():
        return
    with get_conn() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS leads (
                nombre_key TEXT PRIMARY KEY,
                nombre TEXT NOT NULL,
                canal TEXT NOT NULL DEFAULT 'Messenger',
                ref_actual TEXT DEFAULT '',
                primera_vez TEXT DEFAULT 'SI',
                tipo_contacto TEXT DEFAULT 'NUEVO',
                estado_lectura TEXT DEFAULT 'no_leido_nuevo',
                estado_chat TEXT DEFAULT 'PENDIENTE_RESPUESTA',
                pendiente TEXT DEFAULT 'SI',
                programa_interes TEXT DEFAULT '',
                requiere_asistencia_especializada TEXT DEFAULT 'NO',
                motivo_escalado TEXT DEFAULT '-',
                ultimo_mensaje TEXT DEFAULT '',
                msg_hash TEXT DEFAULT '',
                fecha_hilo TEXT DEFAULT '-',
                respuesta_enviada TEXT DEFAULT '-',
                ultimo_mensaje_notificado TEXT DEFAULT '',
                ultima_actualizacion TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS outbox (
                idempotency_key TEXT PRIMARY KEY,
                channel TEXT NOT NULL,
                target TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'PENDING',
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT DEFAULT '',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS browser_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                job_type TEXT NOT NULL,
                target TEXT NOT NULL DEFAULT '',
                payload_json TEXT NOT NULL DEFAULT '{}',
                status TEXT NOT NULL DEFAULT 'PENDING',
                priority INTEGER NOT NULL DEFAULT 5,
                created_at TEXT NOT NULL,
                started_at TEXT DEFAULT '',
                finished_at TEXT DEFAULT '',
                result_json TEXT DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS faq_cache (
                query_hash TEXT PRIMARY KEY,
                query_sample TEXT NOT NULL,
                nivel_rag INTEGER NOT NULL,
                response_json TEXT NOT NULL,
                expires_at INTEGER NOT NULL,
                hits INTEGER NOT NULL DEFAULT 1,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts TEXT NOT NULL,
                agent TEXT NOT NULL,
                action TEXT NOT NULL,
                target TEXT NOT NULL,
                status TEXT NOT NULL,
                meta_json TEXT NOT NULL DEFAULT '{}'
            );

            CREATE TABLE IF NOT EXISTS model_usage_stats (
                model_spec TEXT PRIMARY KEY,
                provider TEXT NOT NULL,
                calls_total INTEGER NOT NULL DEFAULT 0,
                calls_hour INTEGER NOT NULL DEFAULT 0,
                hour_bucket TEXT NOT NULL DEFAULT '',
                tokens_in INTEGER NOT NULL DEFAULT 0,
                tokens_out INTEGER NOT NULL DEFAULT 0,
                avg_latency_ms REAL NOT NULL DEFAULT 0.0,
                last_429_epoch INTEGER NOT NULL DEFAULT 0,
                consecutive_errors INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS fb_posts (
                post_hash TEXT PRIMARY KEY,
                platform TEXT NOT NULL DEFAULT 'facebook',
                post_ref TEXT DEFAULT '',
                post_title TEXT NOT NULL,
                post_full_text TEXT DEFAULT '',
                post_topic TEXT DEFAULT 'GENERAL',
                resumen_comentarios TEXT DEFAULT '',
                fecha TEXT DEFAULT '',
                last_seen_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS fb_comments (
                comment_hash TEXT PRIMARY KEY,
                post_hash TEXT NOT NULL,
                parent_comment_hash TEXT DEFAULT '',
                autor TEXT NOT NULL,
                texto TEXT NOT NULL,
                intent_type TEXT NOT NULL DEFAULT 'OTRO',
                like_ref TEXT DEFAULT '',
                react_ref TEXT DEFAULT '',
                reply_ref TEXT DEFAULT '',
                dm_ref TEXT DEFAULT '',
                page_already_replied INTEGER NOT NULL DEFAULT 0,
                reaction_sent TEXT DEFAULT '',
                status TEXT NOT NULL DEFAULT 'PENDING',
                draft_reply TEXT DEFAULT '',
                model_used TEXT DEFAULT '',
                created_at TEXT NOT NULL,
                processed_at TEXT DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS fb_comment_actions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                comment_hash TEXT NOT NULL,
                autor TEXT NOT NULL,
                action_type TEXT NOT NULL,
                reaction_kind TEXT DEFAULT '',
                reply_text TEXT DEFAULT '',
                model_used TEXT DEFAULT '',
                tokens_used INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_outbox_status ON outbox(status, created_at);
            CREATE INDEX IF NOT EXISTS idx_queue_status ON browser_queue(status, priority, id);
            CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts DESC);
            CREATE INDEX IF NOT EXISTS idx_fb_comments_status ON fb_comments(status, created_at);
            CREATE INDEX IF NOT EXISTS idx_fb_comment_actions_ts ON fb_comment_actions(created_at DESC);
            """
        )
        # Migración idempotente para bases ya existentes
        migrations = [
            ("fb_posts", "post_full_text", "TEXT DEFAULT ''"),
            ("fb_posts", "post_topic", "TEXT DEFAULT 'GENERAL'"),
            ("fb_comments", "parent_comment_hash", "TEXT DEFAULT ''"),
            ("fb_comments", "page_already_replied", "INTEGER NOT NULL DEFAULT 0"),
            ("fb_comments", "reaction_sent", "TEXT DEFAULT ''"),
            ("outbox", "priority", "INTEGER NOT NULL DEFAULT 5"),
            ("outbox", "next_retry_at", "TEXT DEFAULT ''"),
            ("outbox", "error_code", "TEXT DEFAULT ''"),
            ("faq_cache", "embedding_json", "TEXT DEFAULT ''"),
        ]
        for tbl, col, coldef in migrations:
            existing = {r["name"] for r in conn.execute(f"PRAGMA table_info({tbl})").fetchall()}
            if col not in existing:
                conn.execute(f"ALTER TABLE {tbl} ADD COLUMN {col} {coldef}")
        conn.commit()
    _DB_INITIALIZED = True


# ==============================================================================
# 1. BROWSER LOCK (flock anti-colisión para Chromium headless puerto 18801)
# ==============================================================================
@contextlib.contextmanager
def browser_lock(owner: str = "generic", timeout_sec: float = 90.0) -> Iterator[None]:
    """Adquiere un lock exclusivo de archivo (flock) para serializar el uso del navegador."""
    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    fd = LOCK_FILE.open("a+", encoding="utf-8")
    deadline = time.monotonic() + timeout_sec
    acquired = False
    try:
        while True:
            try:
                fcntl.flock(fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        f"Timeout ({timeout_sec}s) esperando lock del navegador meta-business (owner={owner})"
                    )
                time.sleep(0.35)
        fd.seek(0)
        fd.truncate()
        fd.write(f"{owner} {now_lima_iso()}\n")
        fd.flush()
        yield
    finally:
        if acquired:
            try:
                fcntl.flock(fd.fileno(), fcntl.LOCK_UN)
            except Exception:
                pass
        fd.close()


# ==============================================================================
# 2. OUTBOX + IDEMPOTENCIA (Cero envíos duplicados a clientes o Telegram)
# ==============================================================================
def make_idempotency_key(channel: str, target: str, message_context: str) -> str:
    return sha256_short(f"{channel}|{target.strip().lower()}|{message_context.strip().lower()}")


def outbox_already_sent(idempotency_key: str) -> bool:
    init_db()
    with get_conn() as conn:
        row = conn.execute(
            "SELECT status FROM outbox WHERE idempotency_key = ?", (idempotency_key,)
        ).fetchone()
        return bool(row and row["status"] == "SENT")


def outbox_has_recent_or_active_for_target(
    channel: str,
    target: str,
    cooldown_min: int = 10,
    exclude_key: str = "",
) -> tuple[bool, str]:
    """Verifica si ya existe otro envío activo (PENDING/SENDING/DRAFTED) o enviado recientemente (SENT) al mismo contacto."""
    init_db()
    now = dt.datetime.now(LIMA_TZ)
    cooldown_ago = (now - dt.timedelta(minutes=cooldown_min)).isoformat(timespec="seconds")
    active_ago = (now - dt.timedelta(minutes=5)).isoformat(timespec="seconds")
    with get_conn() as conn:
        row = conn.execute(
            """
            SELECT idempotency_key, status, updated_at FROM outbox
            WHERE channel = ?
              AND LOWER(TRIM(target)) = LOWER(TRIM(?))
              AND idempotency_key != ?
              AND (
                (status = 'SENT' AND updated_at >= ?)
                OR (status IN ('PENDING', 'SENDING', 'DRAFTED') AND updated_at >= ?)
              )
            ORDER BY updated_at DESC
            LIMIT 1
            """,
            (channel, target.strip(), exclude_key, cooldown_ago, active_ago),
        ).fetchone()
        if row:
            return True, f"{row['status']} ({row['updated_at']})"
    return False, ""


def outbox_begin(idempotency_key: str, channel: str, target: str, payload: dict[str, Any], cooldown_min: int = 10) -> bool:
    """Registra un envío como PENDING de forma atómica. Retorna False si ya fue SENT o hay otro envío reciente/activo al mismo contacto."""
    init_db()
    ts = now_lima_iso()
    now = dt.datetime.now(LIMA_TZ)
    cooldown_ago = (now - dt.timedelta(minutes=cooldown_min)).isoformat(timespec="seconds")
    active_ago = (now - dt.timedelta(minutes=5)).isoformat(timespec="seconds")
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT status, attempts FROM outbox WHERE idempotency_key = ?", (idempotency_key,)
        ).fetchone()
        if row and row["status"] in ("SENT", "SENDING", "PENDING"):
            conn.commit()
            return False
        if channel == "meta_inbox":
            dup = conn.execute(
                """
                SELECT status FROM outbox
                WHERE channel = 'meta_inbox'
                  AND LOWER(TRIM(target)) = LOWER(TRIM(?))
                  AND idempotency_key != ?
                  AND (
                    (status = 'SENT' AND updated_at >= ?)
                    OR (status IN ('PENDING', 'SENDING') AND updated_at >= ?)
                  )
                LIMIT 1
                """,
                (target.strip(), idempotency_key, cooldown_ago, active_ago),
            ).fetchone()
            if dup:
                conn.commit()
                return False
        if row:
            conn.execute(
                "UPDATE outbox SET status='PENDING', attempts=attempts+1, last_error='', payload_json=?, updated_at=? WHERE idempotency_key=?",
                (json.dumps(payload, ensure_ascii=False), ts, idempotency_key),
            )
        else:
            conn.execute(
                "INSERT INTO outbox(idempotency_key, channel, target, payload_json, status, attempts, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, 'PENDING', 1, ?, ?)",
                (idempotency_key, channel, target, json.dumps(payload, ensure_ascii=False), ts, ts),
            )
        conn.commit()
    return True


def outbox_mark(idempotency_key: str, status: str, error: str = "", error_code: str = "", next_retry_at: str = "") -> None:
    init_db()
    with get_conn() as conn:
        conn.execute(
            "UPDATE outbox SET status=?, last_error=?, error_code=?, next_retry_at=?, updated_at=? WHERE idempotency_key=?",
            (status, error[:300], error_code[:60], next_retry_at, now_lima_iso(), idempotency_key),
        )
        conn.commit()


def outbox_enqueue_draft(
    idempotency_key: str,
    channel: str,
    target: str,
    payload: dict[str, Any],
    priority: int = 3,
    cooldown_min: int = 10,
) -> bool:
    """Encola un borrador IA en outbox con estado DRAFTED sin duplicar por contacto (Plano de Inteligencia v4)."""
    init_db()
    ts = now_lima_iso()
    now = dt.datetime.now(LIMA_TZ)
    cooldown_ago = (now - dt.timedelta(minutes=cooldown_min)).isoformat(timespec="seconds")
    active_ago = (now - dt.timedelta(minutes=15)).isoformat(timespec="seconds")
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT status FROM outbox WHERE idempotency_key = ?", (idempotency_key,)
        ).fetchone()
        if row and row["status"] in ("SENT", "SENDING", "PENDING", "DRAFTED", "MANUAL_REVIEW", "CANCELLED_ALREADY_SENT"):
            conn.commit()
            return False
        if channel == "meta_inbox":
            dup = conn.execute(
                """
                SELECT status FROM outbox
                WHERE channel = 'meta_inbox'
                  AND LOWER(TRIM(target)) = LOWER(TRIM(?))
                  AND idempotency_key != ?
                  AND (
                    (status = 'SENT' AND updated_at >= ?)
                    OR (status IN ('PENDING', 'SENDING', 'DRAFTED', 'RETRY_WAIT') AND updated_at >= ?)
                  )
                LIMIT 1
                """,
                (target.strip(), idempotency_key, cooldown_ago, active_ago),
            ).fetchone()
            if dup:
                conn.commit()
                return False
        if row:
            conn.execute(
                "UPDATE outbox SET status='DRAFTED', priority=?, payload_json=?, updated_at=? WHERE idempotency_key=?",
                (priority, json.dumps(payload, ensure_ascii=False), ts, idempotency_key),
            )
        else:
            conn.execute(
                "INSERT INTO outbox(idempotency_key, channel, target, payload_json, status, attempts, priority, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, 'DRAFTED', 0, ?, ?, ?)",
                (idempotency_key, channel, target, json.dumps(payload, ensure_ascii=False), priority, ts, ts),
            )
        conn.commit()
    return True


def outbox_claim_next(channels: tuple[str, ...] = ("meta_inbox", "meta_comment")) -> dict[str, Any] | None:
    """Reclama atómicamente el siguiente item listo para enviar (DRAFTED o RETRY_WAIT vencido) por prioridad."""
    init_db()
    now_iso = now_lima_iso()
    placeholders = ",".join("?" for _ in channels)
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            f"""
            SELECT * FROM outbox
            WHERE channel IN ({placeholders})
              AND (
                status = 'DRAFTED'
                OR (status = 'RETRY_WAIT' AND (next_retry_at = '' OR next_retry_at <= ?))
              )
            ORDER BY priority ASC, updated_at ASC
            LIMIT 1
            """,
            (*channels, now_iso),
        ).fetchone()
        if not row:
            conn.commit()
            return None
        conn.execute(
            "UPDATE outbox SET status='SENDING', attempts=attempts+1, updated_at=? WHERE idempotency_key=?",
            (now_iso, row["idempotency_key"]),
        )
        conn.commit()
        item = dict(row)
        item["status"] = "SENDING"
        item["attempts"] = int(item.get("attempts", 0)) + 1
        return item


# ==============================================================================
# 3. RATE LIMITING (Control horario de Meta + cooldown por contacto)
# ==============================================================================
def check_meta_rate_limit(
    contact_name: str,
    max_per_hour: int = 20,
    contact_cooldown_min: int = 10,
    exclude_key: str = "",
) -> tuple[bool, str]:
    """Verifica el límite horario global de Meta y el cooldown por contacto usando la tabla outbox."""
    init_db()
    now = dt.datetime.now(LIMA_TZ)
    one_hour_ago = (now - dt.timedelta(hours=1)).isoformat(timespec="seconds")
    cooldown_ago = (now - dt.timedelta(minutes=contact_cooldown_min)).isoformat(timespec="seconds")
    active_ago = (now - dt.timedelta(minutes=5)).isoformat(timespec="seconds")

    with get_conn() as conn:
        hourly = conn.execute(
            "SELECT COUNT(*) AS c FROM outbox WHERE channel IN ('meta_inbox', 'meta_comment') AND status='SENT' AND updated_at >= ?",
            (one_hour_ago,),
        ).fetchone()["c"]
        if hourly >= max_per_hour:
            return False, f"Rate limit horario alcanzado ({hourly}/{max_per_hour} envíos en los últimos 60 min)"

        recent_contact = conn.execute(
            """
            SELECT status, updated_at FROM outbox
            WHERE channel='meta_inbox'
              AND LOWER(TRIM(target))=LOWER(TRIM(?))
              AND idempotency_key != ?
              AND (
                (status='SENT' AND updated_at >= ?)
                OR (status IN ('PENDING', 'SENDING') AND updated_at >= ?)
              )
            ORDER BY updated_at DESC
            LIMIT 1
            """,
            (contact_name.strip(), exclude_key, cooldown_ago, active_ago),
        ).fetchone()
        if recent_contact:
            return False, f"Cooldown activo para '{contact_name}' ({recent_contact['status']}: {recent_contact['updated_at']})"

    return True, f"ok ({hourly}/{max_per_hour} envíos en la última hora)"


# ==============================================================================
# 4. COLA FIFO PERSISTENTE (browser_queue)
# ==============================================================================
def enqueue_job(job_type: str, target: str = "", payload: dict[str, Any] | None = None, priority: int = 5) -> int:
    init_db()
    with get_conn() as conn:
        cur = conn.execute(
            "INSERT INTO browser_queue(job_type, target, payload_json, status, priority, created_at) VALUES (?, ?, ?, 'PENDING', ?, ?)",
            (job_type, target, json.dumps(payload or {}, ensure_ascii=False), priority, now_lima_iso()),
        )
        conn.commit()
        return int(cur.lastrowid)


def claim_next_job() -> dict[str, Any] | None:
    init_db()
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT * FROM browser_queue WHERE status='PENDING' ORDER BY priority ASC, id ASC LIMIT 1"
        ).fetchone()
        if not row:
            conn.commit()
            return None
        conn.execute(
            "UPDATE browser_queue SET status='RUNNING', started_at=? WHERE id=?",
            (now_lima_iso(), row["id"]),
        )
        conn.commit()
        return dict(row)


def finish_job(job_id: int, status: str, result: dict[str, Any]) -> None:
    init_db()
    with get_conn() as conn:
        conn.execute(
            "UPDATE browser_queue SET status=?, finished_at=?, result_json=? WHERE id=?",
            (status, now_lima_iso(), json.dumps(result, ensure_ascii=False)[:2000], job_id),
        )
        conn.commit()


# ==============================================================================
# 5. RAG LIGERO EN 2 NIVELES + FAQ CACHE SEMÁNTICO (Embeddings ONNX :18805 + TTL)
# ==============================================================================
EMBED_SERVER_URL = "http://127.0.0.1:18805/v1/embeddings"


def get_local_embedding(text: str, timeout: float = 1.2) -> list[float] | None:
    """Obtiene vector local (0 tokens API) desde local_embeddings_server.py (:18805). Fallback silencioso a None."""
    import urllib.request

    clean = (text or "").strip()
    if not clean:
        return None
    try:
        payload = json.dumps({"input": [clean]}).encode("utf-8")
        req = urllib.request.Request(
            EMBED_SERVER_URL,
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            items = data.get("data") or []
            if items and isinstance(items[0].get("embedding"), list):
                return [float(x) for x in items[0]["embedding"]]
    except Exception:
        pass
    return None


def cosine_similarity(v1: list[float], v2: list[float]) -> float:
    """Similitud coseno en Python puro (sin dependencias externas)."""
    import math

    if not v1 or not v2 or len(v1) != len(v2):
        return 0.0
    dot = sum(a * b for a, b in zip(v1, v2))
    n1 = math.sqrt(sum(a * a for a in v1))
    n2 = math.sqrt(sum(b * b for b in v2))
    if n1 == 0.0 or n2 == 0.0:
        return 0.0
    return dot / (n1 * n2)


def rag_lookup_fts5(query: str, limit: int = 3, ttl_hours: int = 12, semantic_threshold: float = 0.88) -> dict[str, Any]:
    """Busca en 3 niveles:
    1. faq_cache exacto por hash (0 ms).
    2. faq_cache semántico vía embeddings locales (:18805, similitud coseno >= 0.88, <30 ms, 0 tokens API).
    3. SQLite FTS5 (`kb.sqlite`) guardando el vector para futuros hits semánticos.
    """
    init_db()
    clean_q = re.sub(r"[^\w\sáéíóúñÁÉÍÓÚÑ]", " ", (query or "").strip())
    tokens = [t for t in clean_q.split() if len(t) >= 3][:8]
    if not tokens:
        return {"source": "empty", "chunks": []}

    q_norm = " ".join(sorted(t.lower() for t in tokens))
    q_hash = sha256_short(q_norm)
    now_ep = now_epoch()
    kb_mtime_iso = ""
    if KB_SQLITE_PATH.exists():
        try:
            kb_mtime_iso = dt.datetime.fromtimestamp(KB_SQLITE_PATH.stat().st_mtime, tz=LIMA_TZ).isoformat(timespec="seconds")
        except Exception:
            kb_mtime_iso = ""

    with get_conn() as conn:
        if kb_mtime_iso:
            conn.execute("DELETE FROM faq_cache WHERE updated_at < ?", (kb_mtime_iso,))
            conn.commit()
        cached = conn.execute(
            "SELECT response_json, expires_at FROM faq_cache WHERE query_hash=? AND expires_at > ?",
            (q_hash, now_ep),
        ).fetchone()
        if cached:
            conn.execute("UPDATE faq_cache SET hits = hits + 1 WHERE query_hash=?", (q_hash,))
            conn.commit()
            data = json.loads(cached["response_json"])
            data["cache_hit"] = True
            return data

    # Nivel 1.5: Caché Semántica Vectorial (solo si local_embeddings_server :18805 está activo)
    q_vec = get_local_embedding(clean_q)
    if q_vec:
        best_sim = 0.0
        best_row = None
        with get_conn() as conn:
            sem_rows = conn.execute(
                "SELECT query_hash, response_json, embedding_json FROM faq_cache WHERE expires_at > ? AND embedding_json != '' LIMIT 120",
                (now_ep,),
            ).fetchall()
            for r in sem_rows:
                try:
                    c_vec = json.loads(r["embedding_json"])
                    sim = cosine_similarity(q_vec, c_vec)
                    if sim > best_sim:
                        best_sim = sim
                        best_row = r
                except Exception:
                    continue
            if best_row and best_sim >= semantic_threshold:
                conn.execute("UPDATE faq_cache SET hits = hits + 1 WHERE query_hash=?", (best_row["query_hash"],))
                conn.commit()
                data = json.loads(best_row["response_json"])
                data["cache_hit"] = True
                data["semantic_hit"] = True
                data["similarity"] = round(best_sim, 4)
                return data

    chunks: list[dict[str, str]] = []
    if KB_SQLITE_PATH.exists():
        fts_query = " OR ".join(f'"{t}"' for t in tokens)
        try:
            with sqlite3.connect(str(KB_SQLITE_PATH)) as kb:
                rows = kb.execute(
                    "SELECT url, title, category, snippet(pages_fts, 3, '', '', ' ... ', 28) "
                    "FROM pages_fts WHERE pages_fts MATCH ? ORDER BY bm25(pages_fts) LIMIT ?",
                    (fts_query, limit),
                ).fetchall()
                for url, title, cat, snip in rows:
                    chunks.append(
                        {
                            "url": url,
                            "title": title,
                            "category": cat,
                            "snippet": re.sub(r"\s+", " ", snip or "").strip()[:320],
                        }
                    )
        except Exception:
            pass

    result = {"source": "kb_sqlite_fts5", "cache_hit": False, "chunks": chunks}
    emb_json = json.dumps(q_vec) if q_vec else ""
    with get_conn() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO faq_cache(query_hash, query_sample, nivel_rag, response_json, embedding_json, expires_at, hits, updated_at) "
            "VALUES (?, ?, 2, ?, ?, ?, 1, ?)",
            (q_hash, clean_q[:120], json.dumps(result, ensure_ascii=False), emb_json, now_ep + ttl_hours * 3600, now_lima_iso()),
        )
        conn.commit()
    return result


# ==============================================================================
# 6. SINCRONIZACIÓN DE LEADS Y EVENT LOG (CQRS Lectura Rápida <20ms)
# ==============================================================================
def upsert_leads_batch(leads: list[dict[str, Any]]) -> None:
    init_db()
    with get_conn() as conn:
        for l in leads:
            name = str(l.get("nombre", "")).strip()
            if not name:
                continue
            msg = str(l.get("ultimo_mensaje", ""))
            conn.execute(
                """
                INSERT INTO leads (
                    nombre_key, nombre, canal, ref_actual, primera_vez, tipo_contacto,
                    estado_lectura, estado_chat, pendiente, programa_interes,
                    requiere_asistencia_especializada, motivo_escalado, ultimo_mensaje,
                    msg_hash, fecha_hilo, respuesta_enviada, ultimo_mensaje_notificado,
                    ultima_actualizacion
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(nombre_key) DO UPDATE SET
                    nombre=excluded.nombre,
                    canal=excluded.canal,
                    ref_actual=excluded.ref_actual,
                    primera_vez=excluded.primera_vez,
                    tipo_contacto=excluded.tipo_contacto,
                    estado_lectura=excluded.estado_lectura,
                    estado_chat=excluded.estado_chat,
                    pendiente=excluded.pendiente,
                    programa_interes=excluded.programa_interes,
                    requiere_asistencia_especializada=excluded.requiere_asistencia_especializada,
                    motivo_escalado=excluded.motivo_escalado,
                    ultimo_mensaje=excluded.ultimo_mensaje,
                    msg_hash=excluded.msg_hash,
                    fecha_hilo=excluded.fecha_hilo,
                    respuesta_enviada=excluded.respuesta_enviada,
                    ultimo_mensaje_notificado=excluded.ultimo_mensaje_notificado,
                    ultima_actualizacion=excluded.ultima_actualizacion
                """,
                (
                    name.lower(),
                    name,
                    l.get("canal", "Messenger"),
                    l.get("ref_actual", ""),
                    l.get("primera_vez", "SI"),
                    l.get("tipo_contacto", "NUEVO"),
                    l.get("estado_lectura", "-"),
                    l.get("estado_chat", "-"),
                    l.get("pendiente", "NO"),
                    l.get("programa_interes", ""),
                    l.get("requiere_asistencia_especializada", "NO"),
                    l.get("motivo_escalado", "-"),
                    msg,
                    sha256_short(msg),
                    l.get("fecha_hilo", "-"),
                    l.get("respuesta_enviada", "-"),
                    l.get("ultimo_mensaje_notificado", ""),
                    l.get("ultima_actualizacion", now_lima_iso()),
                ),
            )
        conn.commit()


def record_event(agent: str, action: str, target: str, status: str, meta: dict[str, Any] | None = None) -> None:
    init_db()
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO events(ts, agent, action, target, status, meta_json) VALUES (?, ?, ?, ?, ?, ?)",
            (now_lima_iso(), agent, action, target, status, json.dumps(meta or {}, ensure_ascii=False)),
        )
        conn.commit()


def append_agent_log(agent: str, action: str, target: str, result: str, meta: dict[str, Any] | None = None) -> None:
    """Registra una acción de agente en memorias/agents/<agent>/action_log.jsonl."""
    try:
        adir = HUB / "memorias" / "agents" / agent
        adir.mkdir(parents=True, exist_ok=True)
        entry = {
            "timestamp": now_lima_iso(),
            "agent": agent,
            "action": action,
            "target": target,
            "result": result,
            "meta": meta or {},
        }
        with (adir / "action_log.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except Exception:
        pass


def cqrs_fast_report() -> dict[str, Any]:
    """Vista CQRS de solo lectura (<20ms, 0 tokens, sin abrir Chromium) para reportes en Telegram."""
    init_db()
    with get_conn() as conn:
        total = conn.execute("SELECT COUNT(*) AS c FROM leads").fetchone()["c"]
        pendientes = [
            dict(r)
            for r in conn.execute(
                "SELECT nombre, canal, tipo_contacto, programa_interes, ultimo_mensaje, fecha_hilo "
                "FROM leads WHERE pendiente LIKE 'SI%' ORDER BY ultima_actualizacion DESC"
            ).fetchall()
        ]
        outbox_stats = {
            r["status"]: r["c"]
            for r in conn.execute("SELECT status, COUNT(*) AS c FROM outbox GROUP BY status").fetchall()
        }
        queue_stats = {
            r["status"]: r["c"]
            for r in conn.execute("SELECT status, COUNT(*) AS c FROM browser_queue GROUP BY status").fetchall()
        }
        cache_stats = conn.execute("SELECT COUNT(*) AS entries, COALESCE(SUM(hits), 0) AS total_hits FROM faq_cache").fetchone()
        recent_events = [
            dict(r)
            for r in conn.execute("SELECT ts, agent, action, target, status FROM events ORDER BY id DESC LIMIT 8").fetchall()
        ]

    return {
        "ok": True,
        "ts": now_lima_iso(),
        "db_mode": "SQLite WAL (openclaw_hub.db)",
        "total_leads": total,
        "pendientes_count": len(pendientes),
        "pendientes": pendientes,
        "outbox": outbox_stats,
        "browser_queue": queue_stats,
        "faq_cache": {"entries": cache_stats["entries"], "total_hits": cache_stats["total_hits"]},
        "recent_events": recent_events,
    }


if __name__ == "__main__":
    init_db()
    print(json.dumps(cqrs_fast_report(), ensure_ascii=False, indent=2))
