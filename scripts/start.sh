#!/usr/bin/env bash
# ============================================================
#  fish-pipeline — start all services in tmux sessions
#  Requires: tmux, env vars in .env
# ============================================================
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$SCRIPT_DIR/.."
cd "$ROOT"

# load .env
if [ -f .env ]; then
  set -a; source .env; set +a
else
  echo "❌ .env not found. Run ./scripts/setup.sh first."
  exit 1
fi

BF_PORT="${BETTAFISH_PORT:-8040}"
MF_PORT="${FLASK_PORT:-8041}"
MF_FE_PORT="${MIROFISH_FRONTEND_PORT:-3040}"
ORCH_PORT="${ORCHESTRATOR_PORT:-8042}"

echo "🐟 Starting fish-pipeline services..."

# ── BettaFish ────────────────────────────────────────────────
tmux new-session -d -s fp-bettafish \
  "cd '$ROOT/bettafish' && PORT=$BF_PORT HOST=0.0.0.0 python app.py 2>&1 | tee '$ROOT/outputs/bettafish/logs/app.log'" \
  2>/dev/null || tmux send-keys -t fp-bettafish "" Enter
echo "  ✅ BettaFish       → http://localhost:$BF_PORT  (tmux: fp-bettafish)"

# ── MiroFish backend ─────────────────────────────────────────
tmux new-session -d -s fp-mirofish-backend \
  "cd '$ROOT/mirofish/backend' && FLASK_PORT=$MF_PORT uv run python run.py 2>&1 | tee '$ROOT/outputs/mirofish/logs/backend.log'" \
  2>/dev/null || echo "  ⚠️  fp-mirofish-backend session exists"
mkdir -p "$ROOT/outputs/mirofish/logs"
echo "  ✅ MiroFish backend → http://localhost:$MF_PORT  (tmux: fp-mirofish-backend)"

# ── MiroFish frontend ────────────────────────────────────────
tmux new-session -d -s fp-mirofish-frontend \
  "cd '$ROOT/mirofish/frontend' && VITE_PORT=$MF_FE_PORT VITE_API_BASE_URL=http://localhost:$MF_PORT npm run dev -- --port $MF_FE_PORT 2>&1" \
  2>/dev/null || echo "  ⚠️  fp-mirofish-frontend session exists"
echo "  ✅ MiroFish UI      → http://localhost:$MF_FE_PORT  (tmux: fp-mirofish-frontend)"

# ── Orchestrator ─────────────────────────────────────────────
tmux new-session -d -s fp-orchestrator \
  "cd '$ROOT/orchestrator' && python main.py 2>&1 | tee '$ROOT/outputs/orchestrator/app.log'" \
  2>/dev/null || echo "  ⚠️  fp-orchestrator session exists"
echo "  ✅ Orchestrator API → http://localhost:$ORCH_PORT  (tmux: fp-orchestrator)"

echo ""
echo "══════════════════════════════════════════"
echo "All services started."
echo ""
echo "API docs:       http://localhost:$ORCH_PORT/docs"
echo "BettaFish UI:   http://localhost:$BF_PORT"
echo "MiroFish UI:    http://localhost:$MF_FE_PORT"
echo ""
echo "Monitor:        tmux ls"
echo "Attach:         tmux attach -t fp-bettafish"
echo "Stop all:       ./scripts/stop.sh"
echo "══════════════════════════════════════════"
