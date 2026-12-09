#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

API_PORT="${API_PORT:-8080}"
WEB_PORT="${WEB_PORT:-5173}"
DB_FILE="${DB_FILE:-$ROOT_DIR/rustcdc-dev.db}"
CONFIG_FILE="${CONFIG_FILE:-$ROOT_DIR/rustcdc.config.json}"
WAL_DIR="${WAL_DIR:-$ROOT_DIR/wal}"
MASTER_KEY="${RUSTCDC_MASTER_KEY:-rustcdc-dev-master-key-change-me-in-production}"
RUST_LOG_LEVEL="${RUST_LOG:-info}"

NO_BUILD=0
ALL_IN_ONE=0
SETUP_MODE=0

usage() {
  cat <<'EOF'
用法: ./start_dev.sh [选项]

一键启动 RustCDC 本地开发环境（支持局域网 IP 访问）：
  - 默认同时启动 Rust 服务端 (0.0.0.0:8080，含内嵌 Agent + SQLite) 和 Vite 前端热更新 (0.0.0.0:5173)
  - 局域网内其他设备可直接访问 http://<LAN_IP>:5173 (开发热更新) 或 http://<LAN_IP>:8080 (内嵌静态版)

选项:
  --setup         以首次安装向导/配置文件模式启动（不预设 --db，若无 rustcdc.config.json 自动进入 /install 界面）
  --no-build      跳过 cargo build，直接运行已有 target/debug/rustcdc
  --all-in-one    仅启动单二进制服务端 (8080)，不启动 Vite 开发服务器
  -h, --help      显示帮助信息

常用环境变量:
  API_PORT=8080                 后端监听端口
  WEB_PORT=5173                 前端 Vite 监听端口
  DB_FILE=./rustcdc-dev.db      默认开发模式下的 SQLite 文件路径
  CONFIG_FILE=./rustcdc.config.json  --setup 模式使用的持久化配置文件路径
  RUST_LOG=info                 Rust 日志级别 (debug / info / warn)
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --setup)
      SETUP_MODE=1
      shift
      ;;
    --no-build)
      NO_BUILD=1
      shift
      ;;
    --all-in-one)
      ALL_IN_ONE=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "未知参数: $1" >&2
      usage
      exit 1
      ;;
  esac
done

detect_lan_ip() {
  local ip=""
  if command -v ipconfig >/dev/null 2>&1; then
    for iface in en0 en1 en2 en3; do
      ip="$(ipconfig getifaddr "$iface" 2>/dev/null || true)"
      if [[ -n "$ip" ]]; then
        echo "$ip"
        return 0
      fi
    done
  fi
  if command -v ip >/dev/null 2>&1; then
    ip="$(ip route get 1.1.1.1 2>/dev/null | awk '{for(i=1;i<=NF;i++) if($i=="src") {print $(i+1); exit}}' || true)"
    if [[ -n "$ip" ]]; then
      echo "$ip"
      return 0
    fi
  fi
  if command -v ifconfig >/dev/null 2>&1; then
    ip="$(ifconfig 2>/dev/null | awk '/inet / && $2 != "127.0.0.1" {print $2; exit}' || true)"
    if [[ -n "$ip" ]]; then
      echo "$ip"
      return 0
    fi
  fi
  echo "127.0.0.1"
}

check_port_free() {
  local port="$1"
  local label="$2"
  if command -v lsof >/dev/null 2>&1; then
    if lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; then
      echo "[错误] ${label} 端口 ${port} 已被占用，请先释放或通过环境变量指定其他端口（如 API_PORT=18080 WEB_PORT=15173 ./start_dev.sh）。" >&2
      exit 1
    fi
  fi
}

LAN_IP="${LAN_IP:-$(detect_lan_ip)}"

check_port_free "$API_PORT" "后端"
if [[ "$ALL_IN_ONE" -eq 0 ]]; then
  check_port_free "$WEB_PORT" "前端 Vite"
fi

# 1. 前端依赖与 rust-embed 所需初始构建检查
if [[ ! -d "$ROOT_DIR/web/node_modules" ]]; then
  echo "[1/3] 首次运行，正在安装前端依赖 (web/node_modules)..."
  (cd "$ROOT_DIR/web" && npm install)
fi

if [[ ! -f "$ROOT_DIR/web/dist/index.html" ]]; then
  echo "[1/3] 检测到 web/dist 未构建，先执行一次前端构建以满足 rust-embed..."
  (cd "$ROOT_DIR/web" && npm run build)
  printf '# Keeps web/dist directory present for rust-embed on clean checkouts before `npm run build`.\n' > "$ROOT_DIR/web/dist/.gitkeep"
fi

# 2. 编译 Rust 服务端二进制
BIN_PATH="$ROOT_DIR/target/debug/rustcdc"
if [[ "$NO_BUILD" -eq 0 || ! -x "$BIN_PATH" ]]; then
  echo "[2/3] 正在增量编译 rustcdc 服务端二进制..."
  cargo build -p rustcdc-cli
fi

mkdir -p "$WAL_DIR"

SERVER_PID=""
WEB_PID=""

cleanup() {
  trap - INT TERM EXIT
  echo ""
  echo "正在停止本地开发环境..."
  for pid in "$WEB_PID" "$SERVER_PID"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      pkill -TERM -P "$pid" 2>/dev/null || true
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  for pid in "$WEB_PID" "$SERVER_PID"; do
    if [[ -n "$pid" ]]; then
      wait "$pid" 2>/dev/null || true
    fi
  done
  echo "已全部停止。"
}
trap cleanup INT TERM EXIT

# 3. 启动 Rust 服务端（监听 0.0.0.0 支持局域网访问）
if [[ "$SETUP_MODE" -eq 1 ]]; then
  echo "[3/3] 启动 RustCDC 服务端 - 安装向导/配置文件模式 (0.0.0.0:${API_PORT})..."
  RUST_LOG="$RUST_LOG_LEVEL" \
  "$BIN_PATH" server \
    --listen "0.0.0.0:${API_PORT}" \
    --config "$CONFIG_FILE" \
    --wal-dir "$WAL_DIR" \
    --public-url "http://${LAN_IP}:${API_PORT}" &
else
  echo "[3/3] 启动 RustCDC 服务端 (0.0.0.0:${API_PORT})..."
  RUST_LOG="$RUST_LOG_LEVEL" \
  RUSTCDC_MASTER_KEY="$MASTER_KEY" \
  "$BIN_PATH" server \
    --listen "0.0.0.0:${API_PORT}" \
    --db "sqlite://${DB_FILE}?mode=rwc" \
    --wal-dir "$WAL_DIR" \
    --public-url "http://${LAN_IP}:${API_PORT}" \
    --embedded-agent &
fi
SERVER_PID=$!

# 等待后端健康检查就绪
READY=0
for _ in $(seq 1 60); do
  if ! kill -0 "$SERVER_PID" 2>/dev/null; then
    echo "[错误] RustCDC 服务端启动失败，已提前退出。" >&2
    exit 1
  fi
  if curl -sf "http://127.0.0.1:${API_PORT}/healthz" >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 0.25
done

if [[ "$READY" -ne 1 ]]; then
  echo "[错误] 等待后端 http://127.0.0.1:${API_PORT}/healthz 超时。" >&2
  exit 1
fi

# 启动 Vite 开发服务器（监听 0.0.0.0 支持局域网访问与 HMR 热更新）
if [[ "$ALL_IN_ONE" -eq 0 ]]; then
  echo "启动 Vite 前端开发服务 (0.0.0.0:${WEB_PORT})..."
  (
    cd "$ROOT_DIR/web"
    export VITE_API_TARGET="http://127.0.0.1:${API_PORT}"
    exec "$ROOT_DIR/web/node_modules/.bin/vite" --host 0.0.0.0 --port "$WEB_PORT" --strictPort
  ) &
  WEB_PID=$!
  for _ in $(seq 1 40); do
    if ! kill -0 "$WEB_PID" 2>/dev/null; then
      echo "[错误] Vite 前端开发服务启动失败。" >&2
      exit 1
    fi
    if curl -sf "http://127.0.0.1:${WEB_PORT}/" >/dev/null 2>&1; then
      break
    fi
    sleep 0.2
  done
fi

echo ""
echo "=============================================================="
echo "  RustCDC 本地开发环境已启动（支持局域网访问）"
echo "=============================================================="
if [[ "$ALL_IN_ONE" -eq 0 ]]; then
  echo "  前端控制台 (推荐，支持热更新):"
  echo "    - 局域网: http://${LAN_IP}:${WEB_PORT}"
  echo "    - 本机:   http://127.0.0.1:${WEB_PORT}"
fi
echo "  后端服务 / 内嵌静态控制台:"
echo "    - 局域网: http://${LAN_IP}:${API_PORT}"
echo "    - 本机:   http://127.0.0.1:${API_PORT}"
echo "  接口文档 & 指标:"
echo "    - OpenAPI:    http://${LAN_IP}:${API_PORT}/api/v1/openapi.json"
echo "    - Prometheus: http://${LAN_IP}:${API_PORT}/metrics"
if [[ "$SETUP_MODE" -eq 1 ]]; then
  echo "  安装配置模式:"
  echo "    - 配置文件: ${CONFIG_FILE}"
  if [[ ! -f "$CONFIG_FILE" ]]; then
    echo "    - 首次引导: 浏览器打开上述地址将自动进入 /install 可视化安装向导"
  else
    echo "    - 已检测到配置文件，已自动加载并执行版本化数据库迁移"
  fi
else
  echo "  本地数据:"
  echo "    - SQLite: ${DB_FILE}"
  echo "    - WAL:    ${WAL_DIR}"
fi
echo "  按 Ctrl+C 可一键停止前后端服务"
echo "=============================================================="
echo ""

if [[ -n "$WEB_PID" ]]; then
  wait "$SERVER_PID" "$WEB_PID"
else
  wait "$SERVER_PID"
fi
