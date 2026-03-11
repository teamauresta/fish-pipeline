#!/usr/bin/env bash
# ============================================================
#  fish-pipeline — one-shot setup
#  Run once after cloning to prepare both submodules
# ============================================================
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$SCRIPT_DIR/.."
cd "$ROOT"

echo "🐟 fish-pipeline setup"
echo "══════════════════════"

# 1. env file
if [ ! -f .env ]; then
  cp .env.example .env
  echo "✅ .env created — EDIT IT before starting services"
  echo "   Required keys:"
  echo "   - LITELLM_API_KEY   (your LiteLLM master key)"
  echo "   - TAVILY_API_KEY    (get free at https://app.tavily.com)"
  echo "   - ZEP_API_KEY       (get free at https://app.getzep.com)"
else
  echo "ℹ️  .env already exists — skipping"
fi

# 2. output dirs
mkdir -p outputs/bettafish/reports outputs/bettafish/logs
mkdir -p outputs/mirofish/data outputs/mirofish/reports
mkdir -p outputs/orchestrator
echo "✅ Output directories created"

# 3. submodule deps — MiroFish Node.js frontend
echo ""
echo "📦 Installing MiroFish frontend deps..."
cd mirofish
if command -v npm &>/dev/null; then
  npm install --silent
  cd frontend && npm install --silent && cd ..
  echo "✅ MiroFish Node deps installed"
else
  echo "⚠️  npm not found — install Node.js 18+ then run: cd mirofish && npm run setup"
fi
cd "$ROOT"

# 4. Python deps — MiroFish backend via uv
echo ""
echo "📦 Installing MiroFish Python backend deps..."
cd mirofish/backend
if command -v uv &>/dev/null; then
  uv sync --quiet
  echo "✅ MiroFish Python deps installed (uv)"
elif command -v pip &>/dev/null; then
  pip install -r requirements.txt --quiet
  echo "✅ MiroFish Python deps installed (pip)"
else
  echo "⚠️  Neither uv nor pip found — install manually"
fi
cd "$ROOT"

# 5. Python deps — BettaFish
echo ""
echo "📦 Installing BettaFish Python deps..."
cd bettafish
if command -v pip &>/dev/null; then
  pip install -r requirements.txt --quiet
  echo "✅ BettaFish Python deps installed"
fi
cd "$ROOT"

# 6. Python deps — orchestrator
echo ""
echo "📦 Installing orchestrator deps..."
cd orchestrator
pip install -r requirements.txt --quiet
echo "✅ Orchestrator deps installed"
cd "$ROOT"

echo ""
echo "══════════════════════════════════════════"
echo "✅ Setup complete."
echo ""
echo "Next steps:"
echo "  1. Edit .env — fill in LITELLM_API_KEY, TAVILY_API_KEY, ZEP_API_KEY"
echo "  2. Start services:  ./scripts/start.sh"
echo "  3. Orchestrator API: http://localhost:8042/docs"
echo "  4. MiroFish UI:      http://localhost:3040"
echo "  5. BettaFish UI:     http://localhost:8040"
echo "══════════════════════════════════════════"
