#!/usr/bin/env bash
echo "🛑 Stopping fish-pipeline tmux sessions..."
for s in fp-bettafish fp-mirofish-backend fp-mirofish-frontend fp-orchestrator; do
  tmux kill-session -t "$s" 2>/dev/null && echo "  ✅ killed $s" || echo "  ℹ️  $s not running"
done
echo "Done."
