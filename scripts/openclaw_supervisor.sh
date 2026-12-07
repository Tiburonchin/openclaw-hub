#!/usr/bin/env bash
# OpenClaw Supervisor for Void Linux (sincronizado con parada manual /tmp/openclaw_watcher.paused)
set -euo pipefail

HUB_DIR="${OPENCLAW_HUB_DIR:-$HOME/Proyectos/openclaw-hub}"
LOG_DIR="${OPENCLAW_HOME:-$HOME/.openclaw}/logs"
mkdir -p "$LOG_DIR"

start_watcher() {
  if [ -f /tmp/openclaw_watcher.paused ]; then
    echo "[supervisor] meta_instant_watcher.py pausado manualmente (/tmp/openclaw_watcher.paused)"
    return 0
  fi
  if ! pgrep -f "meta_instant_watcher.py" >/dev/null 2>&1; then
    setsid -f python3 "$HUB_DIR/scripts/meta_instant_watcher.py" </dev/null >> "$LOG_DIR/watcher.log" 2>&1
    echo "[supervisor] iniciado meta_instant_watcher.py"
  fi
}

start_panel() {
  if ! pgrep -f "openclaw-hub/panel/server.py" >/dev/null 2>&1; then
    setsid -f python3 "$HUB_DIR/panel/server.py" </dev/null >> "$LOG_DIR/panel.log" 2>&1
    echo "[supervisor] iniciado panel/server.py"
  fi
}

start_gateway() {
  if ! pgrep -f "openclaw-gateway|openclaw gateway run" >/dev/null 2>&1; then
    setsid -f $HOME/.local/bin/openclaw gateway run </dev/null >> "$LOG_DIR/gateway.log" 2>&1
    echo "[supervisor] iniciado openclaw-gateway"
  fi
}

start_embeddings() {
  if ! pgrep -f "local_embeddings_server.py" >/dev/null 2>&1; then
    setsid -f "$HUB_DIR/.venv-embed/bin/python" "$HUB_DIR/scripts/local_embeddings_server.py" </dev/null >> "$LOG_DIR/embeddings.log" 2>&1
    echo "[supervisor] iniciado local_embeddings_server.py"
  fi
}

case "${1:-status}" in
  start)
    rm -f /tmp/openclaw_watcher.paused
    start_embeddings
    start_gateway
    # Esperar a que OpenClaw Gateway abra :18789 antes de iniciar el Vigía (evita "Couldn't connect to OpenClaw" al arrancar)
    for _ in 1 2 3 4 5 6 7 8 9 10; do
      python3 -c "import socket; s=socket.create_connection(('127.0.0.1', 18789), 0.5); s.close()" >/dev/null 2>&1 && break
      sleep 1
    done
    start_watcher
    start_panel
    ;;
  stop-all)
    touch /tmp/openclaw_watcher.paused
    pkill -f "meta_instant_watcher.py" || true
    pkill -f "openclaw-hub/panel/server.py" || true
    pkill -f "local_embeddings_server.py" || true
    pkill -f "openclaw-gateway|openclaw gateway run" || true
    for _ in 1 2 3 4 5 6; do
      pgrep -f "openclaw-gateway|openclaw gateway run" >/dev/null 2>&1 || break
      sleep 1
    done
    echo "[supervisor] todos los servicios detenidos"
    ;;
  stop-watcher)
    touch /tmp/openclaw_watcher.paused
    pkill -f "meta_instant_watcher.py" || true
    echo "[supervisor] watcher detenido y pausado"
    ;;
  restart-watcher)
    rm -f /tmp/openclaw_watcher.paused
    pkill -f "meta_instant_watcher.py" || true
    sleep 1
    start_watcher
    ;;
  status)
    pgrep -af "openclaw-gateway|meta_instant_watcher.py|openclaw-hub/panel/server.py|local_embeddings_server.py" || true
    ;;
  *)
    echo "Uso: $0 {start|stop-all|stop-watcher|restart-watcher|status}"
    exit 1
    ;;
esac
