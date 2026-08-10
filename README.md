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
