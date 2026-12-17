# Task Breakdown: Real-Time Payment Ledger & Reconciliation Engine (V1)

Follow dependency order. Do not start a task until its prerequisites pass verification.

---

- [x] **T1: Bootstrap Python Project & Tooling (`uv`, `ruff`, `mypy`, `pytest`)**
  - **Acceptance:** `pyproject.toml`, `.env.example`, `.gitignore`, and `src/` + `tests/` package structure exist; `uv sync --all-extras` succeeds cleanly.
  - **Verify:** `uv sync --all-extras; uv run ruff --version; uv run mypy --version; uv run pytest --version`
  - **Files:** `pyproject.toml`, `.env.example`, `.gitignore`, `src/__init__.py`, `src/domain/__init__.py`, `src/infra/__init__.py`

- [x] **T2: Infrastructure — Docker Compose (Kafka KRaft, Postgres 16, Grafana) & `sql/init.sql`**
  - **Acceptance:** `docker compose up -d` starts Kafka (KRaft, 6 partitions on `payment.events`, 1 on `payment.dlq`), PostgreSQL 16, and Grafana with passing healthchecks; `kafka-ui` is gated under `profiles: ["ui"]`. `sql/init.sql` creates all 8 tables, `UNIQUE (payment_id, event_type)`, sign `CHECK` constraints, append-only triggers on ledger tables, partial index on `pending_events`, and seeds 3 accounts.
  - **Verify:** `docker compose up -d; docker compose ps` + `psql` query verifying tables, triggers, and 3 seeded accounts.
  - **Files:** `docker-compose.yml`, `sql/init.sql`

- [x] **T3: Pure Domain Layer (`ledger-domain`) & Unit Tests**
  - **Acceptance:** `src/domain/schemas.py` enforces strict `Decimal` (rejects float imprecision, `<=0`, `>2` decimals, non-`THB`), UTC timestamps, and `PAID`/`REFUNDED`. `src/domain/ledger_service.py` computes 2% fee with `ROUND_HALF_UP` and `merchant = amount - fee`, builds balanced 3-leg entries (`SUM == 0.00`), with zero Kafka/DB imports.
  - **Verify:** `uv run pytest tests/unit -v; uv run ruff check src/domain tests/unit; uv run mypy src/domain tests/unit`
  - **Files:** `src/domain/schemas.py`, `src/domain/ledger_service.py`, `tests/unit/test_ledger_domain.py`

- [x] **T4: Shared Configuration, Structured Logging & Infra Adapters**
  - **Acceptance:** `src/config.py` (`pydantic-settings`), `src/logging_config.py` (`structlog` JSON), `src/infra/db.py` (`psycopg_pool.ConnectionPool` + atomic ledger/pending/duplicate/DLQ repository methods), and `src/infra/kafka_client.py` (producer with `key=payment_id`, manual-commit consumer, DLQ producer) pass lint and strict type checking.
  - **Verify:** `uv run ruff check src; uv run mypy src`
  - **Files:** `src/config.py`, `src/logging_config.py`, `src/infra/db.py`, `src/infra/kafka_client.py`

- [x] **T5: Payment Simulator & Ground-Truth Bank Settlement Generator**
  - **Acceptance:** `src/simulator.py` accepts `--count` and chaos ratios, publishes events to `payment.events` with `key=payment_id` (normal, duplicates, out-of-order `REFUNDED` before `PAID`, corrupt payloads), and writes `data/bank_settlement.csv` excluding fully netted `0.00` refunded payments while injecting controlled `AMOUNT_MISMATCH`, `MISSING_IN_BANK`, and `MISSING_IN_LEDGER` cases.
  - **Verify:** `uv run python -m src.simulator --count 200 --dry-run` (or live publish) + inspect generated `data/bank_settlement.csv`; `uv run ruff check src/simulator.py; uv run mypy src/simulator.py`
  - **Files:** `src/simulator.py`

- [x] **T6: Micro-Batch Ledger Consumer Worker**
  - **Acceptance:** `src/consumer.py` runs micro-batch `consume()`, pre-validates Pydantic in memory, processes each valid event inside a PostgreSQL `SAVEPOINT`, resolves `pending_events` atomically via `FOR UPDATE SKIP LOCKED` on `PAID`, logs duplicates to `duplicate_events`, routes business/data errors (`ALREADY_PAID`, `ALREADY_REFUNDED`, `AMOUNT_MISMATCH_ON_REFUND`, invalid payloads) to `payment.dlq` + `dead_letter_events`, retries infra errors with exponential backoff (never DLQ), commits offsets only after DB commit, and handles `SIGINT`/`SIGTERM` gracefully.
  - **Verify:** Run consumer + `uv run python -m src.simulator --count 1000` → confirm `SUM(signed_amount) == 0.00`, `duplicate_events > 0`, `dead_letter_events > 0`, `pending_events` open count `== 0`.
  - **Files:** `src/consumer.py`

- [x] **T7: Batch Reconciliation Engine (`reconcile.py`)**
  - **Acceptance:** `src/reconcile.py` computes SHA-256 `file_hash`, aggregates `CUSTOMER_CLEARING` net amounts in PostgreSQL with `HAVING SUM(signed_amount) <> 0`, classifies `MATCHED`, `AMOUNT_MISMATCH`, `MISSING_IN_BANK`, and `MISSING_IN_LEDGER`, and persists results to `reconciliation_runs` and `reconciliation_discrepancies`.
  - **Verify:** `uv run python -m src.reconcile --file data/bank_settlement.csv` → prints exact match/mismatch counts matching simulator's injected discrepancies; `uv run mypy src/reconcile.py`.
  - **Files:** `src/reconcile.py`

- [x] **T8: End-to-End Integration Test Suite (Real Docker Kafka + Postgres)**
  - **Acceptance:** `tests/integration/test_pipeline_e2e.py` verifies all 6 required scenarios: (1) double-entry balance zero, (2) idempotency blocks duplicates + logs `duplicate_events`, (3) out-of-order `REFUNDED` before `PAID` + duplicate pending guard, (4) malformed/double-refund/non-THB routed to DLQ without rolling back valid batch siblings, (5) append-only trigger blocks `UPDATE`/`DELETE`, (6) reconciliation detects all 3 discrepancy types and ignores netted `0.00` refunds.
  - **Verify:** `uv run pytest -v; uv run ruff check .; uv run mypy src tests`
  - **Files:** `tests/integration/test_pipeline_e2e.py`

- [x] **T9: Grafana Auto-Provisioned Dashboard, GitHub Actions CI & README**
  - **Acceptance:** Grafana provisioning loads Postgres datasource and 3-row `ledger_overview.json` dashboard automatically on `docker compose up -d`; `.github/workflows/ci.yml` runs `ruff`, `mypy`, and unit tests; `README.md` documents architecture (Mermaid), trade-offs, commands, and benchmark results from a 10,000-event run.
  - **Verify:** `docker compose up -d` → verify Grafana HTTP 200 & dashboard queries return valid data; `uv run ruff check .; uv run mypy src tests; uv run pytest -v`.
  - **Files:** `grafana/provisioning/datasources/postgres.yml`, `grafana/provisioning/dashboards/dashboards.yml`, `grafana/provisioning/dashboards/ledger_overview.json`, `.github/workflows/ci.yml`, `README.md`
