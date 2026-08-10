# Knowledge Graph Update Guide

The knowledge graph in [`knowledge_graph.md`](knowledge_graph.md) is a living
artifact. Keeping it current is mandatory because the `execution_kernel` is
maintained by multiple agents across sessions; out-of-date graphs cause
duplicated work, wrong assumptions, and live-trading bugs.

## When you MUST update the graph

Update `docs/knowledge_graph.md` before you finish a task if you:

1. Add, remove, or rename a component, class, module, or file.
2. Change a data flow between components (e.g., a new event type, a new API
   endpoint, a changed method call).
3. Add or remove an external integration (broker, feed, market, host).
4. Change the dashboard, CI/CD, sync scripts, or documentation structure.
5. Fix a bug whose root cause involved a misunderstood component relationship.
   Document the corrected relationship so the next agent does not rediscover it.

## How to update

1. Open `docs/knowledge_graph.md`.
2. Update the relevant sections:
   - **Mermaid diagram** — add/remove nodes and edges.
   - **Node inventory tables** — add/remove rows, fix file paths.
   - **Edge inventory table** — add/remove/changed relationships.
   - **Files-to-components matrix** — keep tests in sync.
   - **Change log** — append a dated entry describing what changed and why.
3. Run the knowledge-graph check to confirm the file was touched:
   ```bash
   bash scripts/check_knowledge_graph.sh
   ```
4. Commit the graph update in the same commit as the code change, or in a
   immediately following commit with the message prefix `kg:`.

## Validation

A GitHub Action (`.github/workflows/kg-check.yml`) runs on every push. If a
source file under `src/` changed but `docs/knowledge_graph.md` did not, the
workflow emits a warning annotation. Treat this as a soft gate: either update
the graph or explicitly note in the PR why the change does not affect it.

## Automatic sync reminder

The repository also contains a pre-commit hook template at
`.githooks/pre-commit`. To install it locally:

```bash
git config core.hooksPath .githooks
```

The hook blocks commits that modify `src/` without touching
`docs/knowledge_graph.md`. Override with `--no-verify` only for trivial
changes (typos, formatting) that do not alter semantics.

## Knowledge graph ↔ code drift

If you find the graph is wrong **before** you make a change:

- Fix the graph first in a standalone commit.
- Then proceed with your code change.
- This keeps history readable and prevents other agents from acting on stale
  information.
