#!/usr/bin/env python3
"""Servidor Local de Embeddings Multilingüe (OpenAI-compatible /v1/embeddings) en RAM.

Usa FastEmbed (ONNX Runtime CPU) con el modelo `intfloat/multilingual-e5-small` (384 dims,
excelente soporte para español e inglés, ~120 MB en disco, ~350 MB en RAM, <25 ms por lote).
Escucha en http://127.0.0.1:18805/v1/embeddings para OpenClaw memorySearch y RAG local (0 tokens API).

Arranque no bloqueante: abre el socket HTTP inmediatamente y carga el modelo ONNX en un
hilo de fondo, respondiendo 503 `{"ok": false, "loading": true}` durante el warmup.
"""

from __future__ import annotations

import http.server
import json
import os
import socketserver
import threading
import time
from typing import Any

from fastembed import TextEmbedding

HOST = "127.0.0.1"
PORT = int(os.environ.get("OPENCLAW_EMBED_PORT", "18805"))
MODEL_NAME = os.environ.get("OPENCLAW_EMBED_MODEL", "sentence-transformers/paraphrase-multilingual-mpnet-base-v2")
THREADS = int(os.environ.get("OPENCLAW_EMBED_THREADS", "4"))

_EMBEDDER: TextEmbedding | None = None
_READY = threading.Event()
_LOAD_ERROR: str = ""
_LOAD_MS: float = 0.0


def _load_model_background() -> None:
    global _EMBEDDER, _LOAD_ERROR, _LOAD_MS
    print(f"[embed-server] Cargando modelo ONNX en RAM: {MODEL_NAME} (threads={THREADS})...", flush=True)
    t0 = time.monotonic()
    try:
        emb = TextEmbedding(model_name=MODEL_NAME, threads=THREADS)
        _ = list(emb.embed(["warmup posgrado unac"]))
        _EMBEDDER = emb
        _LOAD_MS = round((time.monotonic() - t0) * 1000.0, 1)
        print(f"[embed-server] Listo en {_LOAD_MS} ms -> http://{HOST}:{PORT}/v1/embeddings", flush=True)
    except Exception as exc:
        _LOAD_ERROR = str(exc)
        print(f"[embed-server] ERROR cargando modelo ONNX: {exc}", flush=True)
    finally:
        _READY.set()


class EmbedHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send(self, code: int, payload: dict[str, Any]) -> None:
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:
        if self.path in ("/health", "/v1/models", "/"):
            if _LOAD_ERROR:
                self._send(500, {"ok": False, "loading": False, "error": _LOAD_ERROR, "model": MODEL_NAME})
                return
            if not _READY.is_set() or _EMBEDDER is None:
                self._send(503, {"ok": False, "loading": True, "model": MODEL_NAME})
                return
            self._send(
                200,
                {
                    "ok": True,
                    "loading": False,
                    "load_ms": _LOAD_MS,
                    "model": MODEL_NAME,
                    "object": "list",
                    "data": [{"id": MODEL_NAME, "object": "model"}],
                },
            )
            return
        self._send(404, {"error": "not_found"})

    def do_POST(self) -> None:
        if self.path not in ("/v1/embeddings", "/embeddings"):
            self._send(404, {"error": "not_found"})
            return
        if _LOAD_ERROR:
            self._send(500, {"error": _LOAD_ERROR})
            return
        if not _READY.is_set() or _EMBEDDER is None:
            self._send(503, {"error": "model_loading", "model": MODEL_NAME})
            return

        length = int(self.headers.get("Content-Length", "0") or "0")
        body = self.rfile.read(length).decode("utf-8", errors="replace") if length > 0 else "{}"
        try:
            req = json.loads(body)
        except Exception:
            self._send(400, {"error": "invalid_json"})
            return

        inp = req.get("input", [])
        if isinstance(inp, str):
            texts = [inp]
        elif isinstance(inp, list):
            texts = [str(x) for x in inp]
        else:
            texts = [str(inp)]

        if not texts:
            self._send(200, {"object": "list", "data": [], "model": req.get("model", MODEL_NAME), "usage": {"prompt_tokens": 0, "total_tokens": 0}})
            return

        vectors = [vec.tolist() for vec in _EMBEDDER.embed(texts)]
        data = [{"object": "embedding", "index": idx, "embedding": vec} for idx, vec in enumerate(vectors)]
        approx_tokens = sum(max(1, len(t) // 4) for t in texts)
        self._send(
            200,
            {
                "object": "list",
                "data": data,
                "model": req.get("model", MODEL_NAME),
                "usage": {"prompt_tokens": approx_tokens, "total_tokens": approx_tokens},
            },
        )


class ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


if __name__ == "__main__":
    threading.Thread(target=_load_model_background, daemon=True).start()
    srv = ThreadingHTTPServer((HOST, PORT), EmbedHandler)
    print(f"[embed-server] HTTP activo en http://{HOST}:{PORT} (warmup en segundo plano)", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
