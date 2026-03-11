#!/usr/bin/env bash
# ============================================================
#  fish-pipeline — full deploy sequence
#  Run after secrets are in Infisical
# ============================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "🚀 fish-pipeline K3s deploy"
echo "═══════════════════════════"

echo ""
echo "Step 1/3 — Sync secrets from Infisical..."
bash "$SCRIPT_DIR/infisical-sync.sh"

echo ""
echo "Step 2/3 — Build + import images..."
bash "$SCRIPT_DIR/build-images.sh" all

echo ""
echo "Step 3/3 — Apply manifests..."
kubectl apply -f "$SCRIPT_DIR/fish-pipeline.yaml"

echo ""
echo "⏳ Waiting for pods to be ready..."
kubectl rollout status deployment/bettafish   -n fish-pipeline --timeout=120s
kubectl rollout status deployment/mirofish    -n fish-pipeline --timeout=120s
kubectl rollout status deployment/orchestrator -n fish-pipeline --timeout=60s

echo ""
echo "══════════════════════════════════════════"
echo "✅ fish-pipeline deployed on K3s"
echo ""
echo "Orchestrator API:  http://localhost:30843/docs"
echo "BettaFish UI:      http://localhost:30844"
echo "MiroFish UI:       http://localhost:30845"
echo ""
echo "Status:  kubectl get pods -n fish-pipeline"
echo "Logs:    kubectl logs -f deploy/bettafish -n fish-pipeline"
echo "══════════════════════════════════════════"
