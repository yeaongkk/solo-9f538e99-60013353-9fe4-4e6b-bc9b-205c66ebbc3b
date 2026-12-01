#!/usr/bin/env bash
# 本机无 Docker 时的等价启动方式：六个 uvicorn 进程。
# 容器内的四个后端主机名在本地替换为同一回环网段的不同地址（127.0.0.1~4），
# 全部监听同一端口 18082 —— 与 docker-compose 里“四个服务、同一端口、不同地址”等价。
# 用法: scripts/run_local.sh start|stop|logs
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PYLIBS="${PYLIBS:-/tmp/pylibs}"
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}:$PYLIBS"
RUN_DIR="$ROOT/.run"
mkdir -p "$RUN_DIR"

# name|host|port：四个后端同端口、不同回环地址
SERVICES=(
  "backend-a|127.0.0.1|18082"
  "backend-b|127.0.0.2|18082"
  "backend-c|127.0.0.3|18082"
  "backend-d|127.0.0.4|18082"
)

start() {
  # 先起四个后端
  local spec name host port
  for spec in "${SERVICES[@]}"; do
    IFS='|' read -r name host port <<<"$spec"
    BACKEND_NAME="$name" python3 -m uvicorn app.backend:app \
      --host "$host" --port "$port" >"$RUN_DIR/$name.log" 2>&1 &
    echo $! > "$RUN_DIR/$name.pid"
    sleep 0.3
  done

  # mock：初始两片指向 a/b，换位样例指向 a/b/c/d（同端口四地址）
  BACKEND_A_HOST=127.0.0.1 BACKEND_B_HOST=127.0.0.2 \
  BACKEND_PORT=18082 \
  SWAP_SAMPLE_HOST_1=127.0.0.1 SWAP_SAMPLE_HOST_2=127.0.0.2 \
  SWAP_SAMPLE_HOST_3=127.0.0.3 SWAP_SAMPLE_HOST_4=127.0.0.4 \
  SWAP_SAMPLE_PORT=18082 \
  python3 -m uvicorn app.mock_apiserver:app --host 127.0.0.1 --port 18081 \
    >"$RUN_DIR/mock.log" 2>&1 &
  echo $! > "$RUN_DIR/mock.pid"
  sleep 0.4

  # 网关
  MOCK_APISERVER_URL=http://127.0.0.1:18081 \
  python3 -m uvicorn app.gateway:app --host 127.0.0.1 --port 18080 \
    >"$RUN_DIR/gateway.log" 2>&1 &
  echo $! > "$RUN_DIR/gateway.pid"

  echo "started: gateway=http://127.0.0.1:18080  mock=18081"
  echo "         backends=127.0.0.1~4:18082 (backend-a/b/c/d)"
}

stop() {
  local name
  for name in gateway mock backend-d backend-c backend-b backend-a; do
    [ -f "$RUN_DIR/$name.pid" ] && kill "$(cat "$RUN_DIR/$name.pid")" 2>/dev/null || true
    rm -f "$RUN_DIR/$name.pid"
  done
  echo "stopped"
}

case "${1:-start}" in
  start) start ;;
  stop) stop ;;
  restart) stop; sleep 1; start ;;
  logs) tail -n 80 -f "$RUN_DIR"/*.log ;;
  *) echo "usage: $0 start|stop|restart|logs"; exit 1 ;;
esac
