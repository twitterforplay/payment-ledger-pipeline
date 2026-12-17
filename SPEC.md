# Spec: Real-Time Payment Ledger & Reconciliation Engine — V1

## 0. Capability Map

| Module ID | Responsibility | Depends On |
| :--- | :--- | :--- |
| `infra` | Docker Compose (Kafka KRaft 6-partition topic, Kafka UI, PostgreSQL 16, Grafana auto-provisioning) + `sql/init.sql` (schema, constraints, triggers, indexes, seed accounts) | — |
| `ledger-domain` | Pure Python domain: Pydantic v2 schemas (`PaymentEvent`), `Decimal` double-entry calculator (`ROUND_HALF_UP`), state-transition rules, zero external I/O | — |
| `simulator` | Payment event producer (`key=payment_id`) with configurable Chaos Injection (duplicates, out-of-order, corrupt payloads) + ground-truth `bank_settlement.csv` generator with controlled discrepancies | `infra`, `ledger-domain` |
| `ledger-consumer` | High-throughput micro-batch Kafka consumer (`enable_auto_commit=False`), Pydantic validation, DLQ routing, DB-level idempotency, atomic out-of-order resolution, retry/backoff, graceful shutdown | `infra`, `ledger-domain` |
| `reconciliation` | Batch reconciliation job comparing PostgreSQL `CUSTOMER_CLEARING` net positions against `data/bank_settlement.csv` (SQL-aggregated, SHA-256 audit hash) | `infra`, `ledger-domain` |
| `observability-ci` | Auto-provisioned Grafana 3-row dashboard (JSON), structured JSON logging, GitHub Actions CI (`uv`, `ruff`, `mypy`, `pytest`) | `infra`, `ledger-consumer`, `reconciliation` |

**Build Order:** `infra`, `ledger-domain` → `simulator`, `ledger-consumer` → `reconciliation` → `observability-ci`

---

## 1. Objective

Build a production-grade, event-driven **Real-Time Payment Ledger & Reconciliation Engine** (Kappa + Batch Reconciliation architecture) that guarantees **Zero Financial Discrepancy** (`SUM(signed_amount) == 0.00`) under real-world failure modes: duplicate deliveries, out-of-order events, malformed payloads, and transient database outages.

### Success Criteria (Testable)
1. **Zero-Sum Invariant:** After processing 10,000+ chaotic events, `SELECT COALESCE(SUM(signed_amount), 0) FROM ledger_entries;` equals `0.00` strictly.
2. **Idempotency:** Replaying the same `idempotency_key` N times creates at most 1 row in `ledger_transactions` and increments `duplicate_events` for the N-1 blocked replays.
3. **Out-of-Order Resolution:** When `REFUNDED` arrives before `PAID`, it is parked in `pending_events` (`PENDING`) and atomically settled in the same DB transaction when `PAID` arrives (`RESOLVED`), resulting in a `0.00` net `CUSTOMER_CLEARING` balance for that `payment_id`.
4. **DLQ Isolation:** Corrupt JSON, negative/zero amounts, >2 decimal places, unsupported currencies, or duplicate refunds (different `idempotency_key` for an already-refunded `payment_id`) are routed to Kafka `payment.dlq` + PostgreSQL `dead_letter_events` without crashing the worker.
5. **Reconciliation Accuracy:** `reconcile.py` detects 100% of injected `AMOUNT_MISMATCH`, `MISSING_IN_BANK`, and `MISSING_IN_LEDGER` records with exact `Decimal` diffs.
6. **Performance:** Local Docker consumer sustains ≥ 500 events/sec in micro-batch mode with `ruff`, `mypy`, and all `pytest` unit + integration tests passing green.

---

## 2. Tech Stack

- **Runtime & Packaging:** Python 3.11+, `uv` (`pyproject.toml` + `uv.lock`)
- **Message Broker:** Apache Kafka (Pinned official `apache/kafka:3.9.0` KRaft mode, `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`, explicit `kafka-init` creating 6 partitions on `payment.events` and 1 partition on `payment.dlq`) + optional Kafka UI (`provectuslabs/kafka-ui:v0.7.2`, gated under `profiles: ["ui"]`)
- **Database:** PostgreSQL 16 (`postgres:16-alpine`, ACID, `NUMERIC(18, 2)`, append-only triggers, `DEFERRABLE INITIALLY DEFERRED` zero-sum constraint trigger, partial unique indexes)
- **Dashboard:** Grafana (`grafana/grafana:11.4.0`, provisioned Postgres datasource + JSON dashboard)
- **Core Python Libraries:**
  - `confluent-kafka` (librdkafka-backed producer/consumer)
  - `psycopg[binary,pool]` (v3 with `ConnectionPool`)
  - `pydantic` (v2) + `pydantic-settings` (`.env` config)
  - `structlog` (structured JSON logging)
- **Quality & CI:** `ruff` (lint + format), `mypy` (strict mode), `pytest`, GitHub Actions

---

## 3. Data Contract & Business Rules

### Event Schema (`payment.events`, Kafka Partition Key = `payment_id`)
```json
{
  "event_id": "evt_01J9X...",
  "idempotency_key": "pay_10001_PAID",
  "payment_id": "pay_10001",
  "event_type": "PAID",
  "merchant_id": "MCH_001",
  "customer_id": "CUST_402",
  "amount": "1500.00",
  "currency": "THB",
  "event_timestamp": "2026-12-17T08:15:00Z"
}
```
- **Allowed `event_type`:** `PAID`, `REFUNDED`
- **Allowed `currency` (V1):** `THB` only (any other currency → DLQ `UNSUPPORTED_CURRENCY`)
- **Amount rules:** Strict `Decimal` (reject `float` imprecision, `NaN`, `Infinity`), `0.00 < amount <= 100000000.00`, max 2 decimal places.
- **Timestamps:** ISO-8601 UTC (`Z`) in JSON, `TIMESTAMPTZ` in PostgreSQL.

### Double-Entry Accounting & Rounding Rule (2% Platform Fee)
- **Fee Calculation:**
  - `fee = (amount * Decimal("0.02")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)`
  - `merchant_amount = amount - fee` *(never compute `amount * 0.98` independently)*
- **On `PAID`:**
  - `DEBIT`  `CUSTOMER_CLEARING` `+amount`
  - `CREDIT` `MERCHANT_PAYABLE`  `-merchant_amount`
  - `CREDIT` `PLATFORM_FEE`      `-fee`
- **On `REFUNDED` (full reversal):**
  - `CREDIT` `CUSTOMER_CLEARING` `-amount`
  - `DEBIT`  `MERCHANT_PAYABLE`  `+merchant_amount`
  - `DEBIT`  `PLATFORM_FEE`      `+fee`
- **Invariant Check:** `sum(entry.signed_amount for entry in entries) == Decimal("0.00")` enforced in both Python (`ledger_service.py`) and PostgreSQL `CHECK` constraints.

### Error Classification, Micro-Batch Isolation & Retry Policy
- **Pre-DB Validation Split:** In micro-batch mode (`consumer.consume(batch_size, timeout)`), JSON parsing and Pydantic validation run in memory *before* opening a DB transaction; malformed/invalid events go straight to the DLQ list so they never touch the ledger transaction.
- **Per-Event Savepoint Isolation:** Valid events in a batch execute inside nested PostgreSQL `SAVEPOINT`s (`with conn.transaction():` in `psycopg` v3). If a single event fails a business rule (`ALREADY_PAID`, `ALREADY_REFUNDED`, `ALREADY_PENDING_REFUND`, `AMOUNT_MISMATCH_ON_REFUND`), only that event rolls back and routes to DLQ — the rest of the batch commits cleanly. When `PAID` arrives and resolves a parked `REFUNDED` from `pending_events`, the `PAID` posting and the pending `REFUNDED` resolution run in separate nested savepoints so a corrupt/mismatched parked `REFUNDED` marks itself `REJECTED` + routes to DLQ without rolling back the valid `PAID`.
- **Data Errors (Non-Retryable → DLQ + Commit Offset):** Malformed JSON, Pydantic validation error, `UNSUPPORTED_CURRENCY`, `ALREADY_PAID` / `ALREADY_REFUNDED` (conflict on `UNIQUE (payment_id, event_type)` with a different `idempotency_key`), `ALREADY_PENDING_REFUND` (conflict on open pending refund with different `idempotency_key`), `AMOUNT_MISMATCH_ON_REFUND` (refund amount != original paid amount).
- **Infra Errors (Retryable → Exponential Backoff, NEVER DLQ, NEVER Commit Offset):** PostgreSQL connection loss, serialization/deadlock error, Kafka broker timeout. Retry up to 5 times (`0.5s, 1s, 2s, 4s, 8s`); if still failing, log critical error and exit non-zero for container restart.

### Reconciliation Definition
- Compares `data/bank_settlement.csv` (`payment_id, bank_amount, currency`) against PostgreSQL `SUM(signed_amount)` on `account_id = 'CUSTOMER_CLEARING'` grouped by `payment_id` with **`HAVING SUM(signed_amount) <> 0`** (aggregated inside SQL, not loaded raw into Python RAM).
- **Refunded Netting Rule:** Payments that were `PAID` and subsequently `REFUNDED` net to `0.00` in `CUSTOMER_CLEARING`. Both `bank_settlement.csv` (aggregated by `payment_id` via `Decimal`, filtering net `!= 0`) and the SQL ledger query (`HAVING SUM(signed_amount) <> 0`) **exclude fully netted (`0.00`) payments**, preventing false `MISSING_IN_BANK` alerts.
- Classifies into: `MATCHED`, `AMOUNT_MISMATCH`, `MISSING_IN_BANK`, `MISSING_IN_LEDGER`.
- Records SHA-256 `file_hash` in `reconciliation_runs` for auditability.

---

## 4. Database Schema Highlights (`sql/init.sql`)

- **`accounts`**: `account_id` (PK), `account_type`, `name` — seeded with `CUSTOMER_CLEARING`, `MERCHANT_PAYABLE`, `PLATFORM_FEE`.
- **`ledger_transactions`**: `tx_id` (UUID PK), `payment_id`, `idempotency_key` (`UNIQUE NOT NULL`), `event_id`, `event_type`, `merchant_id`, `customer_id`, `currency`, `event_timestamp` (`TIMESTAMPTZ`), `created_at` (`TIMESTAMPTZ`).
  - Constraint: `CONSTRAINT uq_ledger_tx_payment_event_type UNIQUE (payment_id, event_type)` (DB-level guard against `ALREADY_PAID` / `ALREADY_REFUNDED` from distinct `idempotency_key`s).
  - Append-only trigger blocking `UPDATE` and `DELETE`.
  - Indexes: `(created_at DESC)` (plus implicit unique indexes on `idempotency_key` and `(payment_id, event_type)`).
- **`ledger_entries`**: `entry_id` (BIGSERIAL PK), `tx_id` (FK), `account_id` (FK), `direction` (`DEBIT`/`CREDIT`), `amount` (`NUMERIC(18,2) CHECK (amount > 0)`), `signed_amount` (`NUMERIC(18,2)`), `created_at`.
  - Constraint: `CHECK ((direction = 'DEBIT' AND signed_amount = amount) OR (direction = 'CREDIT' AND signed_amount = -amount))`.
  - Append-only trigger blocking `UPDATE` and `DELETE`.
  - `DEFERRABLE INITIALLY DEFERRED` constraint trigger enforcing `SUM(signed_amount) = 0.00` per `tx_id` at transaction `COMMIT` time (blocks unbalanced raw SQL as well as buggy app code).
  - Indexes: `(tx_id)`, `(account_id, created_at DESC)`.
- **`pending_events`**: `event_id` (PK), `idempotency_key` (`UNIQUE NOT NULL`), `payment_id`, `payload` (`JSONB`), `status` (`PENDING`/`RESOLVED`/`REJECTED`/`EXPIRED`), `created_at`, `resolved_at`.
  - Partial Unique Index: `uq_pending_payment_open ON pending_events(payment_id) WHERE status = 'PENDING'` (prevents multiple open pending refunds for the same `payment_id` with different `idempotency_key`s).
- **`duplicate_events`**: `dup_id` (BIGSERIAL PK), `kafka_partition` (`INT`), `kafka_offset` (`BIGINT`), `idempotency_key`, `payment_id`, `event_type`, `detected_at` (`TIMESTAMPTZ`), with `UNIQUE (kafka_partition, kafka_offset)` for crash-recovery idempotency.
- **`dead_letter_events`**: `dlq_id` (BIGSERIAL PK), `kafka_partition` (`INT`), `kafka_offset` (`BIGINT`), `raw_payload` (`TEXT`), `error_reason` (`TEXT`), `failed_at` (`TIMESTAMPTZ`), with `UNIQUE (kafka_partition, kafka_offset)` for crash-recovery idempotency.
- **`reconciliation_runs`** & **`reconciliation_discrepancies`**: Tracks `run_id`, `file_hash`, counts, and exact `Decimal` diffs.

---

## 5. Commands

```powershell
# Infrastructure
docker compose up -d                 # Core: Kafka (KRaft), PostgreSQL 16, Grafana
docker compose --profile ui up -d    # Core + Kafka UI (optional)
docker compose down -v

# Python Environment & Quality
uv sync --all-extras
uv run ruff check .
uv run ruff format --check .
uv run mypy src tests
uv run pytest tests/unit -v
uv run pytest tests/integration -v

# Run Pipeline (native Windows/Linux/macOS CLI entrypoints via pyproject.toml)
uv run consume
uv run simulate --count 10000
uv run reconcile --file data/bank_settlement.csv
```

---

## 6. Project Structure

```text
payment-ledger-pipeline/
├── SPEC.md
├── docker-compose.yml
├── pyproject.toml
├── .env.example
├── .github/workflows/ci.yml
├── sql/
│   └── init.sql
├── grafana/
│   └── provisioning/
│       ├── datasources/postgres.yml
│       └── dashboards/
│           ├── dashboards.yml
│           └── ledger_overview.json
├── src/
│   ├── __init__.py
│   ├── config.py              # pydantic-settings
│   ├── logging_config.py      # structlog JSON logging
│   ├── domain/
│   │   ├── __init__.py
│   │   ├── schemas.py         # Pydantic v2 models + Decimal validation
│   │   └── ledger_service.py  # Pure double-entry math & state rules (no I/O)
│   ├── infra/
│   │   ├── __init__.py
│   │   ├── db.py              # psycopg v3 ConnectionPool & repositories
│   │   └── kafka_client.py    # Producer/Consumer wrappers + DLQ sender
│   ├── simulator.py           # Event generator + Chaos + bank_settlement.csv
│   ├── consumer.py            # Micro-batch consumer loop + graceful shutdown
│   └── reconcile.py           # SQL-aggregated reconciliation job
└── tests/
    ├── unit/
    │   └── test_ledger_domain.py
    └── integration/
        └── test_pipeline_e2e.py
```

---

## 7. Code Style

- Strict type annotations on all functions (`mypy --strict`).
- Pure domain logic in `src/domain/` must never import `confluent_kafka` or `psycopg`.
- Example:
```python
from decimal import Decimal, ROUND_HALF_UP

FEE_RATE = Decimal("0.02")
CENT = Decimal("0.01")


def calculate_fee_split(amount: Decimal) -> tuple[Decimal, Decimal]:
    """Return (merchant_amount, platform_fee) guaranteeing sum == amount."""
    fee = (amount * FEE_RATE).quantize(CENT, rounding=ROUND_HALF_UP)
    merchant_amount = amount - fee
    return merchant_amount, fee
```

---

## 8. Testing Strategy

- **Unit Tests (`tests/unit/`):** Fast, zero external dependencies. Covers `Decimal` rounding edge cases (`0.01`, `100.33`, `999999.99`), zero-sum invariant for `PAID` and `REFUNDED`, Pydantic rejection of negative/float/3-decimal/non-THB payloads.
- **Integration Tests (`tests/integration/`):** Runs against real Docker PostgreSQL + Kafka. Covers:
  1. `test_double_entry_balance_zero`
  2. `test_idempotency_blocks_duplicate` (and logs to `duplicate_events`)
  3. `test_out_of_order_refund_before_paid` (atomic resolution + duplicate pending guard)
  4. `test_malformed_and_invalid_events_routed_to_dlq` (including double-refund & non-THB)
  5. `test_append_only_ledger_blocks_update_delete`
  6. `test_reconciliation_detects_all_discrepancies`

---

## 9. Boundaries

- **Always:** Use `Decimal` and `NUMERIC(18,2)`; keep timestamps UTC; parameterize all SQL queries; commit Kafka offsets only after DB commit or DLQ persistence; run `ruff`, `mypy`, and `pytest` before marking any task done.
- **Ask First:** Changing DB schema after Phase 1, adding new Python dependencies, changing fee rate or supported currencies.
- **Never:** Use `float` for money; commit `.env` or secrets; `UPDATE`/`DELETE` ledger rows; send transient DB/infra errors to DLQ; skip or weaken failing tests.

---

## 10. Out of Scope (V2 Deferred)

- **Multi-Currency FX Ledger:** Deferred to V2; V1 enforces `THB` only to keep `SUM(signed_amount) = 0.00` unambiguous across a single currency.
- **Confluent Schema Registry (Avro/Protobuf):** Deferred to V2; V1 uses Pydantic v2 JSON contracts to keep local Docker lightweight.
- **PostgreSQL Monthly Table Partitioning:** Deferred to V2; V1 schema includes `created_at TIMESTAMPTZ` and indexes ready for range partitioning.
- **Background Pending-Event Sweeper / Cron:** Deferred to V2; V1 exposes a SQL query/Grafana panel for `PENDING` items older than TTL (`300s`).
- **Kubernetes / Cloud IaC (Terraform) & Prometheus Exporter:** Deferred to V2; V1 uses Docker Compose + Grafana direct Postgres queries.

---

## 11. Spec Decisions (Approved)

- **Status:** Approved (V1)
- **Workspace Location:** `C:\Users\acer\Desktop\payment-ledger-pipeline`
- **Fee Rate & Currency:** 2% platform fee (`ROUND_HALF_UP`), `THB`-only for V1.
- **Reconciliation Netting:** Fully refunded payments (`SUM(signed_amount) = 0.00`) excluded from both `bank_settlement.csv` and SQL reconciliation query (`HAVING SUM(signed_amount) <> 0`).
- **DB State Guard:** `UNIQUE (payment_id, event_type)` enforced at PostgreSQL level alongside `UNIQUE (idempotency_key)`.
- **Micro-batch Isolation:** Pre-DB Pydantic validation + per-event PostgreSQL `SAVEPOINT` isolation.
- **Docker RAM Profile:** `kafka-ui` gated under `profiles: ["ui"]`.
