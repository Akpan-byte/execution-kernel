#!/usr/bin/env bash
# Verify that docs/knowledge_graph.md is updated whenever src/ changes.
# Used in CI and locally. Exits 0 if the graph is up to date.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

# Determine the diff range. In CI, GITHUB_SHA is the merge commit; compare
# against the previous commit. Locally, default to HEAD~1..HEAD.
BASE_REF="${KG_BASE_REF:-HEAD~1}"

if ! git rev-parse "$BASE_REF" >/dev/null 2>&1; then
  echo "No previous commit found; knowledge-graph check skipped."
  exit 0
fi

CHANGED_FILES=$(git diff --name-only "$BASE_REF" HEAD 2>/dev/null || true)

if [ -z "$CHANGED_FILES" ]; then
  echo "No changed files; knowledge-graph check skipped."
  exit 0
fi

if ! echo "$CHANGED_FILES" | grep -q '^src/'; then
  echo "No src/ changes; knowledge-graph check skipped."
  exit 0
fi

if echo "$CHANGED_FILES" | grep -q '^docs/knowledge_graph.md'; then
  echo "Knowledge graph updated alongside src/ changes. OK."
  exit 0
fi

echo "WARNING: src/ files changed but docs/knowledge_graph.md was not updated."
echo "Please update the knowledge graph or run with --no-verify for trivial changes."
exit 1
