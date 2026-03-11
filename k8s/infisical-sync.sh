#!/usr/bin/env bash
# ============================================================
#  fish-pipeline — sync secrets from Infisical → K8s Secret
#
#  Run this BEFORE applying fish-pipeline.yaml
#  Re-run whenever you rotate keys in Infisical
#
#  Requires: infisical CLI, kubectl
#  Infisical project: fish-pipeline (or use --projectId flag)
# ============================================================
set -euo pipefail

NAMESPACE="fish-pipeline"
SECRET_NAME="fish-pipeline-secrets"
INFISICAL_URL="http://localhost:8280"

echo "🔐 Syncing fish-pipeline secrets from Infisical → K8s..."

# Pull secrets from Infisical using machine identity token
# Adjust --env and --path as needed
SECRETS=$(infisical secrets \
  --domain "$INFISICAL_URL" \
  --env prod \
  --path /fish-pipeline \
  --format dotenv 2>/dev/null)

if [ -z "$SECRETS" ]; then
  echo "❌ No secrets returned from Infisical."
  echo "   Make sure you have secrets at path /fish-pipeline in Infisical."
  echo "   And that you are authenticated: infisical login --domain $INFISICAL_URL"
  exit 1
fi

# Parse dotenv format into kubectl --from-literal args
LITERAL_ARGS=()
while IFS= read -r line; do
  # skip blank lines and comments
  [[ -z "$line" || "$line" == \#* ]] && continue
  key="${line%%=*}"
  val="${line#*=}"
  # strip surrounding quotes if any
  val="${val%\"}"
  val="${val#\"}"
  val="${val%\'}"
  val="${val#\'}"
  LITERAL_ARGS+=("--from-literal=${key}=${val}")
done <<< "$SECRETS"

# Ensure namespace exists
kubectl get namespace "$NAMESPACE" &>/dev/null || kubectl create namespace "$NAMESPACE"

# Create or replace secret
kubectl create secret generic "$SECRET_NAME" \
  --namespace "$NAMESPACE" \
  "${LITERAL_ARGS[@]}" \
  --dry-run=client -o yaml | kubectl apply -f -

echo "✅ Secret '$SECRET_NAME' synced to namespace '$NAMESPACE'"
echo ""
echo "Verify:  kubectl get secret $SECRET_NAME -n $NAMESPACE"
