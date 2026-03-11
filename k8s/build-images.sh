#!/usr/bin/env bash
# ============================================================
#  fish-pipeline — build Docker images and import into K3s
#
#  Run from the project root:
#    ./k8s/build-images.sh           # build all
#    ./k8s/build-images.sh bettafish # build one
# ============================================================
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TARGET="${1:-all}"

build_and_import() {
  local name="$1"
  local context="$2"
  local image="fish-pipeline/${name}:latest"

  echo ""
  echo "🔨 Building ${image}..."
  docker build -t "$image" "$context"

  echo "📦 Importing ${image} into K3s..."
  docker save "$image" | sudo k3s ctr images import -

  echo "✅ ${image} ready in K3s"
}

case "$TARGET" in
  bettafish)
    build_and_import "bettafish" "$ROOT/bettafish"
    ;;
  mirofish)
    build_and_import "mirofish" "$ROOT/mirofish"
    ;;
  orchestrator)
    build_and_import "orchestrator" "$ROOT/orchestrator"
    ;;
  all)
    echo "🐟 Building all fish-pipeline images..."
    echo ""
    echo "⚠️  BettaFish image is large (~2GB) — Playwright + Chromium + ffmpeg."
    echo "   First build will take 5-10 min. Subsequent builds use cache."
    echo ""

    build_and_import "bettafish"   "$ROOT/bettafish"
    build_and_import "mirofish"    "$ROOT/mirofish"
    build_and_import "orchestrator" "$ROOT/orchestrator"

    echo ""
    echo "══════════════════════════════════════════"
    echo "✅ All images built and imported."
    echo ""
    echo "Verify:  sudo k3s ctr images list | grep fish-pipeline"
    echo "Deploy:  kubectl apply -f k8s/fish-pipeline.yaml"
    echo "══════════════════════════════════════════"
    ;;
  *)
    echo "Usage: $0 [bettafish|mirofish|orchestrator|all]"
    exit 1
    ;;
esac
