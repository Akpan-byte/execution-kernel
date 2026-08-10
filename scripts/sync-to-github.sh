#!/usr/bin/env bash
# Sync local execution_kernel changes to GitHub.
# Run manually or from cron. It only commits when there are changes.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

if ! git diff --cached --quiet 2>/dev/null || [ -n "$(git status --porcelain)" ]; then
  TIMESTAMP=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
  git add -A
  git commit -m "auto-sync: ${TIMESTAMP}" || true
  git push origin main
  echo "Synced at ${TIMESTAMP}"
else
  echo "No changes to sync"
fi
