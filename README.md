# Execution Kernel

Reusable, broker/prop-firm-agnostic execution kernel for prop-firm futures trading.

See [PLAN.md](PLAN.md) for the master plan and phase breakdown.

## Package layout

This package uses a `src/` layout:

```
execution_kernel/
├── pyproject.toml
├── README.md
├── PLAN.md
├── src/
│   └── execution_kernel/
│       ├── __init__.py
│       ├── config.py
│       ├── types.py
│       ├── events.py
│       ├── journal.py
│       ├── interfaces.py
│       ├── kernel.py
│       ├── strategy_port.py
│       ├── account/
│       ├── broker/
│       ├── feed/
│       ├── lifecycle/
│       ├── risk/
│       ├── strategy/
│       └── logging/
└── tests/
    └── unit/
```

## Development

```bash
pip install -e ".[dev,orjson]"
pytest
mypy src
ruff check src tests
```

## Knowledge graph

This project maintains a living knowledge graph in
[`docs/knowledge_graph.md`](docs/knowledge_graph.md). Every non-trivial change
to `src/` must update the graph. See
[`docs/knowledge_graph_update_guide.md`](docs/knowledge_graph_update_guide.md)
for the protocol and the pre-commit / CI checks that enforce it.

## Dashboard

A static dashboard is served from `docs/index.html` on GitHub Pages at
`https://akpan-byte.github.io/execution-kernel/`. It polls the Control Plane
API; set the API URL in the dashboard header to point at your running kernel
(e.g., `http://localhost:8000` or the Dublin VPS).
