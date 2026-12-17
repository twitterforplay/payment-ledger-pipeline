# Implementation Plan: Real-Time Payment Ledger & Reconciliation Engine (V1)

Source of truth: [SPEC.md](../SPEC.md)

## 1. Architecture & Dependency Graph

```text
  [T1: Project Bootstrap]
          │
     ┌────┴────┐
     ▼         ▼
[T2: Infra]  [T3: Domain + Unit Tests]   <── Can be built in parallel
  (Docker,     (schemas.py, ledger_service.py,
   init.sql)    test_ledger_domain.py)
     │         │
     └────┬────┘
          ▼
   [T4: Shared Infra Layer]
   (config.py, logging_config.py, db.py, kafka_client.py)
          │
     ┌────┴────────────────┐
     ▼                     ▼
[T5: Simulator]      [T6: Ledger Consumer]   <── Can be built in parallel
  (Chaos + CSV)        (Micro-batch, Savepoint,
                        DLQ, Out-of-order, Retry)
     │                     │
     └────┬────────────────┘
          ▼
   [T7: Reconciliation Engine]
   (reconcile.py — SQL-aggregated + SHA-256)
          │
          ▼
   [T8: Integration Tests (E2E)]
   (6 real Docker Kafka + Postgres tests)
          │
          ▼
   [T9: Grafana Dashboard + CI + README]
   (Auto-provisioned 3-row JSON, GitHub Actions, Docs)
```

## 2. Implementation Order & Verification Checkpoints

### Checkpoint 1 — Foundation (`T1` → `T2` & `T3`)
- Bootstrap `pyproject.toml` (`uv`), `.env.example`, `.gitignore`.
- Bring up Docker Compose (Kafka KRaft 6-partition `payment.events` + 1-partition `payment.dlq`, PostgreSQL 16 with `sql/init.sql`, Grafana; `kafka-ui` under `profiles: ["ui"]`).
- Implement pure domain (`src/domain/schemas.py`, `src/domain/ledger_service.py`) and verify 100% unit test pass + `ruff` + `mypy --strict`.
- **Gate:** `docker compose ps` all healthy, `psql` shows tables/triggers/constraints/seed accounts, `uv run pytest tests/unit -v` green.

### Checkpoint 2 — Data Plane (`T4` → `T5` & `T6`)
- Build `src/config.py`, `src/logging_config.py`, `src/infra/db.py` (`psycopg_pool`), and `src/infra/kafka_client.py`.
- Build `src/simulator.py` (configurable count + chaos rates, `key=payment_id`, writes `data/bank_settlement.csv` excluding fully netted `0.00` payments + controlled discrepancies).
- Build `src/consumer.py` (micro-batch `consume()`, in-memory Pydantic split, per-event `SAVEPOINT` isolation, atomic `PAID` + `pending_events` `FOR UPDATE SKIP LOCKED` resolution, `UniqueViolation` distinction between `idempotency_key` duplicate vs `(payment_id, event_type)` DLQ, exponential backoff on infra errors, graceful `SIGINT`/`SIGTERM` shutdown).
- **Gate:** Run simulator (1,000 events) + consumer end-to-end → `SUM(signed_amount) = 0.00`, `duplicate_events > 0`, `dead_letter_events > 0`, `pending_events` resolved to `0` open.

### Checkpoint 3 — Reconciliation & Verification (`T7` → `T8`)
- Build `src/reconcile.py` using SQL `HAVING SUM(signed_amount) <> 0` on `CUSTOMER_CLEARING` + SHA-256 `file_hash`.
- Implement full integration test suite (`tests/integration/test_pipeline_e2e.py`) covering all 6 required scenarios against real Docker Postgres + Kafka.
- **Gate:** `uv run pytest -v` (unit + integration), `uv run ruff check .`, `uv run mypy src tests` all green.

### Checkpoint 4 — Observability, CI & Polish (`T9`)
- Add Grafana auto-provisioned datasource + 3-row `ledger_overview.json` dashboard (Financial Integrity, Real-Time Throughput & Pending Queue, Reconciliation & DLQ Tables).
- Add `.github/workflows/ci.yml` (runs `ruff`, `mypy`, and `pytest tests/unit`).
- Write concise `README.md` with Mermaid architecture diagram, trade-offs, and exact run commands.
- **Gate:** Open Grafana at `http://localhost:3000` with live 10,000-event run showing Checksum `0.00` and all panels populated.

## 3. Key Risks & Mitigations

| Risk | Impact | Mitigation |
| :--- | :--- | :--- |
| Kafka KRaft `ADVERTISED_LISTENERS` misconfig on Docker Desktop Windows | Host Python scripts cannot connect to Kafka | Configure dual listeners (`PLAINTEXT://kafka:29092` internal, `PLAINTEXT_HOST://localhost:9092` external) + verify with topic init container before writing Python |
| 1 bad business-rule event rolling back an entire micro-batch | Data loss or infinite retry loop | Validate Pydantic pre-DB, wrap each event in a PostgreSQL `SAVEPOINT` (`with conn.transaction():`), catch `UniqueViolation` by `constraint_name` |
| Duplicate `idempotency_key` vs `(payment_id, event_type)` conflict confusion | Duplicates sent to DLQ or double-refunds silently dropped | Check `ON CONFLICT (idempotency_key) DO NOTHING RETURNING tx_id` first; catch `UniqueViolation` on `uq_ledger_tx_payment_event_type` → route to DLQ |
| `REFUNDED` netted to `0.00` causing false `MISSING_IN_BANK` | False reconciliation discrepancies | Enforce `HAVING SUM(signed_amount) <> 0` in SQL and exclude netted `0.00` payments from `bank_settlement.csv` |
| Machine RAM pressure (8GB) | Docker containers OOM or sluggish | Gate `kafka-ui` under `profiles: ["ui"]`; set modest JVM heap (`KAFKA_HEAP_OPTS=-Xmx512M -Xms256M`) |
