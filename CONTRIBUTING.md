# Contributing to DATANEXUS

1. Fork the repository and create a feature branch from `main`.
2. Create a Python 3.12 virtual environment and install dependencies:
   ```bash
   python3.12 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   pip install --no-deps -e ".[dev]"
   ```
3. Maintain modular separation across `sources/`, `ingestion/`, `quality/`, `storage/`, `processing/`, `streaming/`, `orchestration/`, `recovery/`, `lineage/`, and `api/`.
4. Include type hints, docstrings, structured logs, and unit/integration tests for any new connector, transformation, or API endpoint.
5. Verify the full test suite passes before opening a pull request:
   ```bash
   pytest tests/ -v
   ```
