#!/usr/bin/env bash
# ╔══════════════════════════════════════════════════════════════════╗
# ║            TruNotify — Local Environment Setup Script           ║
# ║  Run once after downloading the project:  bash setup.sh        ║
# ╚══════════════════════════════════════════════════════════════════╝

set -e

# ── Colors ──────────────────────────────────────────────────────────
GREEN='\033[0;32m'; CYAN='\033[0;36m'; YELLOW='\033[1;33m'
RED='\033[0;31m'; BOLD='\033[1m'; RESET='\033[0m'

ok()   { echo -e "${GREEN}  ✔  ${RESET}$1"; }
info() { echo -e "${CYAN}  →  ${RESET}$1"; }
warn() { echo -e "${YELLOW}  ⚠  ${RESET}$1"; }
fail() { echo -e "${RED}  ✖  ${RESET}$1"; exit 1; }
hr()   { echo -e "\n${BOLD}$1${RESET}"; echo "───────────────────────────────────────"; }

echo ""
echo -e "${BOLD}╔══════════════════════════════════════════════════╗${RESET}"
echo -e "${BOLD}║         TruNotify  ·  Local Setup                ║${RESET}"
echo -e "${BOLD}╚══════════════════════════════════════════════════╝${RESET}"
echo ""

# ── Check platform ──────────────────────────────────────────────────
OS="$(uname -s)"
case "$OS" in
  Darwin*) PLATFORM="macOS" ;;
  Linux*)  PLATFORM="Linux" ;;
  MINGW*|CYGWIN*|MSYS*) PLATFORM="Windows (Git Bash)" ;;
  *) PLATFORM="Unknown ($OS)" ;;
esac
info "Platform detected: $PLATFORM"

# ── 1. Node.js ──────────────────────────────────────────────────────
hr "1 / 5  · Checking Node.js"
if command -v node &>/dev/null; then
  NODE_VER=$(node --version)
  NODE_MAJOR=$(node --version | sed 's/v//' | cut -d. -f1)
  if [ "$NODE_MAJOR" -lt 18 ]; then
    fail "Node.js $NODE_VER found but version ≥18 is required. Install from https://nodejs.org"
  fi
  ok "Node.js $NODE_VER"
else
  fail "Node.js not found. Install from https://nodejs.org (LTS recommended)"
fi

# ── 2. npm ──────────────────────────────────────────────────────────
if command -v npm &>/dev/null; then
  ok "npm $(npm --version)"
else
  fail "npm not found (should ship with Node.js)"
fi

# ── 3. Docker ───────────────────────────────────────────────────────
hr "2 / 5  · Checking Docker"
DOCKER_OK=false
if command -v docker &>/dev/null; then
  if docker info &>/dev/null 2>&1; then
    ok "Docker $(docker --version | awk '{print $3}' | tr -d ',')"
    DOCKER_OK=true
  else
    warn "Docker installed but daemon not running. Start Docker Desktop."
  fi
else
  warn "Docker not found — skipping container steps."
  warn "Install from https://www.docker.com/products/docker-desktop"
fi

# ── 4. Create .env file ─────────────────────────────────────────────
hr "3 / 5  · Setting up environment file"
if [ -f ".env" ]; then
  warn ".env already exists — skipping (delete it to regenerate)"
else
  if [ -f ".env.example" ]; then
    cp .env.example .env
    ok ".env created from .env.example"
  else
    # Write defaults inline if no example file
    cat > .env << 'ENVEOF'
PORT=4000
NODE_ENV=development
LOG_LEVEL=info
REDIS_HOST=127.0.0.1
REDIS_PORT=6379
REDIS_PASSWORD=
REDIS_TLS=false
OFFLINE_QUEUE_TTL=86400
MAX_OFFLINE_QUEUE=100
RATE_LIMIT_WINDOW_MS=60000
RATE_LIMIT_MAX_PER_USER=100
RATE_LIMIT_MAX_API=1000
RATE_LIMIT_MAX_GLOBAL=1000000
HEARTBEAT_INTERVAL_MS=30000
PRODUCER_BATCH_SIZE=500
PRODUCER_FLUSH_INTERVAL_MS=50
PRODUCER_MAX_RETRIES=3
PRODUCER_RETRY_DELAY_MS=200
ENVEOF
    ok ".env created with default values"
  fi
fi

# Confirm key values
REDIS_HOST=$(grep '^REDIS_HOST=' .env | cut -d= -f2)
PORT=$(grep '^PORT=' .env | cut -d= -f2)
info "Server will listen on port  : ${PORT:-4000}"
info "Redis connection target     : ${REDIS_HOST:-127.0.0.1}:$(grep '^REDIS_PORT=' .env | cut -d= -f2 || echo 6379)"

# ── 5. Install npm deps ─────────────────────────────────────────────
hr "4 / 5  · Installing npm dependencies"
if [ ! -d "node_modules" ]; then
  info "Running npm install…"
  npm install
  ok "Dependencies installed"
else
  info "node_modules exists — running npm install to check for updates…"
  npm install
  ok "Dependencies up to date"
fi

# ── 6. Run tests ────────────────────────────────────────────────────
hr "5 / 5  · Running tests"
info "Executing test suite (no Redis required)…"
if npm test; then
  ok "All tests passed"
else
  fail "Tests failed — check output above before starting the server"
fi

# ── 7. Start Redis ──────────────────────────────────────────────────
hr "Optional  · Starting Redis"
if [ "$DOCKER_OK" = true ]; then
  # Check if Redis is already running on the configured port
  REDIS_PORT_VAL=$(grep '^REDIS_PORT=' .env | cut -d= -f2 || echo 6379)
  if command -v redis-cli &>/dev/null && redis-cli -p "$REDIS_PORT_VAL" ping &>/dev/null 2>&1; then
    ok "Redis already reachable on port $REDIS_PORT_VAL"
  else
    info "Starting Redis container on port $REDIS_PORT_VAL…"
    docker run -d \
      --name trunotify-redis \
      -p "${REDIS_PORT_VAL}:6379" \
      --restart unless-stopped \
      redis:7-alpine \
      redis-server --appendonly yes --maxmemory 512mb --maxmemory-policy allkeys-lru \
      2>/dev/null || {
        # Container may already exist — try to start it
        docker start trunotify-redis 2>/dev/null || \
        warn "Could not start Redis container — it may already be running under a different name"
      }

    # Wait for Redis to be ready
    info "Waiting for Redis to be ready…"
    for i in {1..10}; do
      if docker exec trunotify-redis redis-cli ping &>/dev/null 2>&1; then
        ok "Redis is ready"; break
      fi
      sleep 0.5
    done
  fi
else
  warn "Docker unavailable — start Redis manually before running the server."
  warn "  macOS:  brew install redis && brew services start redis"
  warn "  Ubuntu: sudo apt install redis-server && sudo systemctl start redis"
  warn "  Docker: docker run -d -p 6379:6379 redis:7-alpine"
fi

# ── Done ─────────────────────────────────────────────────────────────
echo ""
echo -e "${BOLD}╔══════════════════════════════════════════════════╗${RESET}"
echo -e "${BOLD}║              Setup complete!                     ║${RESET}"
echo -e "${BOLD}╚══════════════════════════════════════════════════╝${RESET}"
echo ""
echo -e "  ${GREEN}Start the server:${RESET}"
echo -e "    ${CYAN}npm start${RESET}         # production"
echo -e "    ${CYAN}npm run dev${RESET}       # auto-restart on file change"
echo ""
echo -e "  ${GREEN}Run tests:${RESET}"
echo -e "    ${CYAN}npm test${RESET}"
echo ""
echo -e "  ${GREEN}Full stack (Redis + 2 nodes + Nginx):${RESET}"
echo -e "    ${CYAN}docker-compose up${RESET}"
echo ""
echo -e "  ${GREEN}Send a test notification:${RESET}"
PORT_VAL=$(grep '^PORT=' .env | cut -d= -f2 || echo 4000)
echo -e "    ${CYAN}curl -X POST http://localhost:${PORT_VAL}/notify \\"
echo -e "      -H 'Content-Type: application/json' \\"
echo -e "      -d '{\"userIds\":[\"user-1\"],\"type\":\"test\",\"title\":\"Hello from TruNotify!\"}'${RESET}"
echo ""
