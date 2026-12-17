# Real-Time Payment Ledger & Reconciliation Engine

Production-grade, event-driven **Double-Entry Payment Ledger & Bank Settlement Reconciliation Engine** built with **Apache Kafka (KRaft)**, **PostgreSQL 16**, **Python 3.12 (`uv`)**, and **Grafana**.

Designed to guarantee **Zero Financial Discrepancy (`SUM(signed_amount) = 0.00`)** under chaotic distributed failure modes: duplicate deliveries, out-of-order `REFUNDED` before `PAID`, malformed/poison payloads, and transient database outages.

---

## Architecture (Kappa + Batch Reconciliation)

```mermaid
flowchart LR
    SIM["Payment Simulator<br/>(Chaos Injection + CSV)"] -->|"key = payment_id<br/>(6 Partitions)"| KAFKA["Apache Kafka (KRaft)<br/>payment.events"]
    SIM -->|"Non-zero net +<br/>controlled discrepancies"| CSV["data/bank_settlement.csv"]

    KAFKA -->|"Micro-batch consume<br/>manual offset commit"| WORKER["Ledger Consumer Worker<br/>(Pydantic + Savepoints)"]
    WORKER -->|"Data / Business Error"| DLQ["Kafka DLQ<br/>payment.dlq"]
    WORKER -->|"ACID Double-Entry<br/>Append-Only + Zero-Sum Trigger"| PG["PostgreSQL 16<br/>Ledger / Pending / Dup / DLQ"]

    PG -->|"SQL HAVING SUM <> 0<br/>+ optional --since/--until"| RECON["Reconciliation Job<br/>(SHA-256 Audit)"]
    CSV --> RECON
    RECON -->|"Runs & Discrepancies"| PG

    PG -->|"Auto-provisioned<br/>3-Row Dashboard"| GRAFANA["Grafana 11.4<br/>(127.0.0.1:3000)"]
```

---

## Key Engineering Guarantees

- **Strict Monetary Precision:** Zero `float` usage anywhere. Python uses `Decimal` (`ROUND_HALF_UP` for 2% platform fee, `merchant_amount = amount - fee` to prevent 1-satang drift, omitting zero-amount fee legs on micro-payments `< 0.25 THB`); PostgreSQL enforces `NUMERIC(18, 2)`.
- **Database-Enforced Accounting Invariants:**
  - `CHECK` constraint enforcing `DEBIT = +amount` and `CREDIT = -amount`.
  - Append-only triggers blocking `UPDATE` and `DELETE` on `ledger_transactions` and `ledger_entries`.
  - `DEFERRABLE INITIALLY DEFERRED` constraint trigger verifying `SUM(signed_amount) = 0.00` per `tx_id` at `COMMIT` time.
  - `UNIQUE (idempotency_key)` for safe replay deduplication + `UNIQUE (payment_id, event_type)` preventing double-pay/double-refund from distinct keys.
- **Per-Event Savepoint Isolation:** Micro-batches validate JSON/Pydantic in memory before opening a DB transaction, then run each event in a nested PostgreSQL `SAVEPOINT` so 1 bad event never rolls back valid siblings.
- **Atomic Out-of-Order Resolution + Audit Trail:** `REFUNDED` arriving before `PAID` parks in `pending_events` with its original `(kafka_partition, kafka_offset)`. When `PAID` arrives, the parked refund settles atomically via `FOR UPDATE` in a nested savepoint; if the parked refund is invalid (`AMOUNT_MISMATCH_ON_REFUND`), `PAID` stays committed while the refund is marked `REJECTED` and dead-lettered with its original Kafka offset.
- **Data Error vs Infra Error Separation:** Data/business errors route to `payment.dlq` + `dead_letter_events` (with NUL-byte sanitization and crash-recovery idempotency). Transient DB outages retry with exponential backoff (`0.5s`–`8.0s`) and never commit offsets or drop events to DLQ.
- **Security Hygiene:** All Docker ports bound to `127.0.0.1` only, `SecretStr` + `.env` (never committed), PostgreSQL `scram-sha-256`, Grafana anonymous access disabled, parameterized SQL only, `ruff` Bandit security rules (`S`) + `mypy --strict`.

---

## Live Operational Dashboard (Grafana)

![Grafana Operational Dashboard](docs/grafana_dashboard.png)

---

## Verified Benchmark (10,000 Base Payments / 11,840 Chaos Events)

Measured locally on Docker Desktop (Windows + WSL 2, single consumer worker — **296.6 events/sec**):

| Metric | Injected / Expected | Verified in PostgreSQL | Status |
| :--- | :---: | :---: | :---: |
| **Simulator Throughput** | 11,840 events | **21,694 events/sec** (0.55s) | ✅ |
| **Global Ledger Checksum (`SUM(signed_amount)`)** | `0.00` | **`0.00`** | ✅ |
| **Settled `PAID` / `REFUNDED`** | `10,000` / `1,140` | **`10,000` / `1,140`** | ✅ |
| **Out-of-Order `pending_events`** | `291` pairs | **`RESOLVED = 291`, `PENDING = 0`** | ✅ |
| **Duplicates Blocked (`duplicate_events`)** | `400` | **`400`** | ✅ |
| **DLQ Isolated (`dead_letter_events`)** | `300` | **`300`** | ✅ |
| **Reconciliation Match Rate** | `8,852` matched | **99.86%** (`8,852` matched, `22,179,233.78 THB`) | ✅ |
| **Reconciliation Discrepancies** | `4` mismatch / `4` missing bank / `4` missing ledger | **`4` / `4` / `4` (0 false positives on 1,140 refunds)** | ✅ |

---

## Quick Start

### 1. Configure Environment & Start Infrastructure
```powershell
Copy-Item .env.example .env
# Edit .env and set strong local values for POSTGRES_PASSWORD and GRAFANA_ADMIN_PASSWORD

docker compose up -d                 # Core: Kafka KRaft (6 partitions), Postgres 16, Grafana
# Optional Kafka UI (on-demand to save RAM):
# docker compose --profile ui up -d
```

### 2. Install Python Dependencies (`uv`)
```powershell
uv sync --all-extras
```

### 3. Run the Pipeline
```powershell
# Terminal 1: Start micro-batch consumer (Ctrl+C for graceful shutdown)
uv run consume

# Terminal 2: Publish 10,000 chaotic payments + generate data/bank_settlement.csv
uv run simulate --count 10000

# Run bank settlement reconciliation (optional --since / --until UTC window supported)
uv run reconcile --file data/bank_settlement.csv
```

### 4. View Grafana Dashboard
Open `http://127.0.0.1:3000/d/payment-ledger-overview` and sign in using `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` from `.env`.

### 5. Run Quality Checks & Tests
```powershell
uv run ruff check .
uv run ruff format --check .
uv run mypy src tests
uv run pytest -v          # Runs 27 unit tests + 6 E2E tests against isolated payment_ledger_test DB
```

---

## Business Impact & Operational Boundaries

- **Idempotency (`Duplicates Blocked`):** Runs downstream of the payment gateway — it prevents **double-booking / double-crediting merchants** on Kafka redeliveries (card double-charge prevention lives upstream at the payment gateway).
- **Stakeholder & OLTP/OLAP Separation:**
  - **DE / SRE:** Monitors this Grafana dashboard (`Posted TPS`, `DLQ`, `Pending Queue`, `Checksum = 0.00`). Outage detection relies on `Posted TPS` / Consumer Lag dropping to `0` (not cumulative `Total Gross Volume`).
  - **Finance Ops:** Consumes automated reconciliation outputs/alerts (`Match Rate < 100%` triggers investigation; `MISSING_IN_BANK` often reflects **T+1 cutoff / timing differences** rather than lost funds).
  - **DA / BI, DS & Executives:** Never query OLTP PostgreSQL directly in production — downstream consumers read from a **Read Replica or CDC/ELT → Data Warehouse**. Data Science models (e.g., refund-velocity fraud detection) use behavioral signals in `ledger_transactions` and `REJECTED` refunds rather than infrastructure noise (`duplicate_events` / `dead_letter_events`).

---

## Architecture Trade-Offs (Local V1 vs Cloud Production V2)

| Dimension | Local V1 (This Repo) | Cloud Production (V2 Target) |
| :--- | :--- | :--- |
| **Kafka Cluster** | 1 KRaft broker (`RF=1`), `PLAINTEXT` on `127.0.0.1` | 3+ brokers (`RF=3`, `min.insync.replicas=2`), TLS + SASL/SCRAM |
| **Horizontal Scaling** | 6 partitions on `payment.events` (`key=payment_id`); 1 worker (~296 eps over WSL2 loopback) | Scale consumer group up to 6+ pods (or increase partitions) for linear throughput scaling |
| **Schema Governance** | Strict Pydantic v2 JSON contract | Confluent Schema Registry (Avro/Protobuf) with backward compatibility checks |
| **Storage Growth** | Indexed `created_at TIMESTAMPTZ` tables; Grafana queries OLTP directly | PostgreSQL monthly range partitioning + CDC (Debezium) / Read Replica to Data Warehouse for DA/BI/DS; incremental balance rollups instead of full-table `SUM()` |
| **Reconciliation & Cutoff** | Single-run CSV match (`100%` = green, `< 100%` = alert) | Automated daily T+1 cutoff handling (distinguishing timing differences from true missing funds) + alerting to Finance Ops |
| **Currency & Fees** | `THB`-only, flat 2% fee, full refunds | Multi-currency FX clearing accounts (`GROUP BY currency`), merchant fee tiers, partial refunds |
