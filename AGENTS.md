# Repository Guidelines

## Project Structure & Module Organization
- Core automation lives in `main.py`, which exposes FastAPI endpoints for Google Sheets sync and Hunter lookups via `/mcp` tools.
- Batch data staging runs through `pipeline_runner.py`, processing nine CSV stages from `data/inputs/` into `data/outputs/`; treat generated CSVs as disposable artifacts.
- Supporting enrichers, prototypes, and state-specific scripts live in `archive/`, `scripts/`, and top-level helpers such as `lead_scoring.py` and `scan_sheets.py`.
- Keep secrets (for example `service_account.json`) outside version control and mirror the directory layout when extending new stages or agents.

## Architecture & Data Flow
- Sheets serves as the shared datastore: FastAPI appends rows, while offline enrichers read/write CSVs for review before syncing back.
- `run_bulk.sh` streams `domains.txt` into `/hunter/domain_search_to_sheets`, so ensure the API runs on port `8080` and `jq` is installed for streaming responses.
- Prefer reusing pipeline stages and utility modules instead of duplicating logic inside new agents or notebooks.

## Build, Test, and Development Commands
- `python -m venv venv && source venv/bin/activate && pip install -r requirements.txt` — bootstrap a local environment with pinned dependencies.
- `uvicorn main:app --reload --port 8080` — launch the API; verify with `curl 127.0.0.1:8080/health`.
- `python pipeline_runner.py --from 1 --to 5` — execute a focused stage window for validation before full runs.
- `bash run_bulk.sh` — batch Hunter lookups; keep the API running and throttle input to respect rate limits.

## Coding Style & Naming Conventions
- Follow PEP 8 with four-space indents, clear function boundaries, and docstrings when the flow is non-trivial.
- Use `snake_case` for functions and variables, `UPPER_CASE` for configuration constants (e.g., `SHEET_ID`), and descriptive CSV filenames that reflect pipeline stages.
- Check `os.getenv` early, raise explicit errors for missing credentials, and centralize shared helpers to keep `pipeline_runner.py` composable.

## Testing Guidelines
- No formal suite yet; run relevant pipeline windows and inspect `data/outputs/*.csv` before merging.
- Smoke-test critical endpoints with `curl` or `httpx`, exercising `/health`, `/mcp/*`, and Hunter domain search flows.
- Document manual checks in PRs until lightweight `pytest` cases under `tests/` exist; prefer temporary CSV fixtures when adding coverage.

## Commit & Pull Request Guidelines
- Write concise, imperative commit messages such as `Add lead scoring thresholds`; keep subjects under ~60 characters and expand context in the body when needed.
- Squash related commits, call out required environment variables or sheet IDs, and link Hunter or Sheets setup notes when onboarding new agents.
- Pull requests should outline the goal, touched stages or scripts, expected outputs or commands to rerun, and include screenshots only if UI-facing artifacts change.

## Security & Configuration Tips
- Load credentials via `.env` or your shell keyring, setting `SHEET_ID`, `GSERVICE_JSON`/`GSERVICE_JSON_PATH`, and `HUNTER_API_KEY` before invoking remote services.
- Keep service account JSON outside the repository and double-check that generated CSVs do not carry PII before sharing.
- Scale concurrency cautiously; `run_bulk.sh` and Hunter quotas can throttle requests, so stagger batch jobs and monitor Sheet append latency.
