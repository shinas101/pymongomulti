# Contributing to PyMongoMulti

## Development Setup

```bash
python -m venv .venv
source .venv/bin/activate  # or .venv\Scripts\activate on Windows
pip install -e ".[dev]"
```

## Running Checks

```bash
ruff check src tests
mypy src
pytest tests/unit
```

## Running Integration Tests

Start the 3-cluster + reference MongoDB topology:

```bash
docker compose up -d --wait
pytest tests/integration
```
