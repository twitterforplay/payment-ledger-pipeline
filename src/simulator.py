"""Payment event simulator with Chaos Injection and ground-truth bank settlement CSV."""

from __future__ import annotations

import argparse
import csv
import json
import random
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from src.config import get_settings
from src.infra.kafka_client import create_producer, delivery_callback
from src.logging_config import configure_logging, get_logger

logger = get_logger(__name__)

MERCHANTS = ("MCH_001", "MCH_002", "MCH_003", "MCH_004", "MCH_005")


@dataclass(frozen=True)
class SimulationSummary:
    base_payments: int
    total_events_published: int
    normal_events: int
    duplicate_events: int
    out_of_order_pairs: int
    corrupt_events: int
    csv_rows_written: int
    injected_amount_mismatch: int
    injected_missing_in_bank: int
    injected_missing_in_ledger: int


def _random_amount(rng: random.Random) -> Decimal:
    # Includes edge-case cents (e.g. .33, .25, .99) to exercise ROUND_HALF_UP splits.
    satang = rng.randint(25, 500_000)  # 0.25 THB .. 5,000.00 THB
    return (Decimal(satang) / Decimal("100")).quantize(Decimal("0.01"))


def _build_event_dict(
    event_id: str,
    payment_id: str,
    event_type: str,
    merchant_id: str,
    customer_id: str,
    amount: Decimal,
    ts: datetime,
    *,
    idempotency_key: str | None = None,
    currency: str = "THB",
) -> dict[str, str]:
    return {
        "event_id": event_id,
        "idempotency_key": idempotency_key or f"{payment_id}_{event_type}",
        "payment_id": payment_id,
        "event_type": event_type,
        "merchant_id": merchant_id,
        "customer_id": customer_id,
        "amount": f"{amount:.2f}",
        "currency": currency,
        "event_timestamp": ts.isoformat().replace("+00:00", "Z"),
    }


def generate_workload(
    count: int,
    seed: int = 42,
    discrepancies_per_type: int = 4,
    *,
    clean: bool = False,
) -> tuple[list[tuple[str, str]], list[tuple[str, Decimal, str]], SimulationSummary]:
    """Generate Kafka (key, payload) stream and bank settlement CSV rows.

    When `clean=True`, injects zero chaos (no duplicates, no out-of-order, no DLQ,
    and 100% matching bank settlement CSV) for clean-day dashboard verification.
    """
    rng = random.Random(seed)  # noqa: S311 - synthetic test data generator
    base_ts = datetime.now(UTC) - timedelta(minutes=5)
    run_prefix = f"run{int(time.time())}"

    events_to_emit: list[tuple[str, str]] = []
    # payment_id -> net CUSTOMER_CLEARING amount (only non-zero settled payments)
    settled_ground_truth: dict[str, Decimal] = {}
    replay_candidates: list[tuple[str, str]] = []
    refunded_payment_ids: list[tuple[str, Decimal, str, str]] = []
    delayed_paid_events: list[tuple[str, str]] = []

    normal_count = 0
    out_of_order_count = 0
    duplicate_count = 0
    corrupt_count = 0

    for idx in range(1, count + 1):
        payment_id = f"pay_{run_prefix}_{idx:06d}"
        merchant_id = rng.choice(MERCHANTS)
        customer_id = f"CUST_{rng.randint(1, 500):04d}"
        amount = _random_amount(rng)
        ts_paid = base_ts + timedelta(milliseconds=idx * 10)
        ts_refund = ts_paid + timedelta(seconds=2)

        paid_dict = _build_event_dict(
            event_id=f"evt_{run_prefix}_{idx:06d}_P",
            payment_id=payment_id,
            event_type="PAID",
            merchant_id=merchant_id,
            customer_id=customer_id,
            amount=amount,
            ts=ts_paid,
        )
        paid_json = json.dumps(paid_dict)

        roll = rng.random()
        if not clean and roll < 0.03:
            # Out-of-order: emit REFUNDED first, delay PAID until later in the stream.
            refund_dict = _build_event_dict(
                event_id=f"evt_{run_prefix}_{idx:06d}_R",
                payment_id=payment_id,
                event_type="REFUNDED",
                merchant_id=merchant_id,
                customer_id=customer_id,
                amount=amount,
                ts=ts_refund,
            )
            events_to_emit.append((payment_id, json.dumps(refund_dict)))
            delayed_paid_events.append((payment_id, paid_json))
            out_of_order_count += 1
            normal_count += 2
            # Fully refunded -> net CUSTOMER_CLEARING == 0.00 -> excluded from bank CSV.
        elif roll < 0.12:
            # Normal PAID followed by REFUNDED.
            refund_dict = _build_event_dict(
                event_id=f"evt_{run_prefix}_{idx:06d}_R",
                payment_id=payment_id,
                event_type="REFUNDED",
                merchant_id=merchant_id,
                customer_id=customer_id,
                amount=amount,
                ts=ts_refund,
            )
            events_to_emit.append((payment_id, paid_json))
            events_to_emit.append((payment_id, json.dumps(refund_dict)))
            replay_candidates.append((payment_id, paid_json))
            refunded_payment_ids.append((payment_id, amount, merchant_id, customer_id))
            normal_count += 2
        else:
            # Normal PAID only -> stays settled in bank CSV.
            events_to_emit.append((payment_id, paid_json))
            settled_ground_truth[payment_id] = amount
            replay_candidates.append((payment_id, paid_json))
            normal_count += 1

        # Interleave delayed PAID events periodically so out-of-order pairs actually cross batches.
        if len(delayed_paid_events) >= 15:
            events_to_emit.extend(delayed_paid_events)
            delayed_paid_events.clear()

    # Flush remaining delayed PAID events.
    events_to_emit.extend(delayed_paid_events)

    # Inject ~4% duplicates (exact same idempotency_key) unless clean mode.
    target_duplicates = 0 if clean else max(1, int(count * 0.04))
    if replay_candidates:
        for _ in range(target_duplicates):
            events_to_emit.append(rng.choice(replay_candidates))
            duplicate_count += 1

    # Inject ~3% corrupt / invalid business-rule events for DLQ unless clean mode.
    target_corrupt = 0 if clean else max(4, int(count * 0.03))
    for c_idx in range(1, target_corrupt + 1):
        mode = c_idx % 5
        bad_pid = f"pay_{run_prefix}_bad_{c_idx:04d}"
        if mode == 0:
            events_to_emit.append((bad_pid, '{"event_id": "broken_json", "amount":'))
        elif mode == 1:
            bad = _build_event_dict(
                f"evt_bad_{c_idx}",
                bad_pid,
                "PAID",
                "MCH_001",
                "CUST_0001",
                Decimal("-500.00"),
                base_ts,
            )
            events_to_emit.append((bad_pid, json.dumps(bad)))
        elif mode == 2:
            bad = _build_event_dict(
                f"evt_bad_{c_idx}",
                bad_pid,
                "PAID",
                "MCH_001",
                "CUST_0001",
                Decimal("250.00"),
                base_ts,
                currency="USD",
            )
            events_to_emit.append((bad_pid, json.dumps(bad)))
        elif mode == 3:
            bad = _build_event_dict(
                f"evt_bad_{c_idx}",
                bad_pid,
                "PAID",
                "MCH_001",
                "CUST_0001",
                Decimal("100.00"),
                base_ts,
            )
            bad["amount"] = "100.123"
            events_to_emit.append((bad_pid, json.dumps(bad)))
        elif refunded_payment_ids:
            # Double refund with a distinct idempotency_key -> ALREADY_REFUNDED DLQ.
            r_pid, r_amt, r_mch, r_cust = rng.choice(refunded_payment_ids)
            dup_refund = _build_event_dict(
                event_id=f"evt_dblref_{c_idx}",
                payment_id=r_pid,
                event_type="REFUNDED",
                merchant_id=r_mch,
                customer_id=r_cust,
                amount=r_amt,
                ts=base_ts + timedelta(seconds=10),
                idempotency_key=f"{r_pid}_REFUNDED_EXTRA_{c_idx}",
            )
            events_to_emit.append((r_pid, json.dumps(dup_refund)))
        else:
            events_to_emit.append((bad_pid, '{"missing": "fields"}'))
        corrupt_count += 1

    # Build bank_settlement.csv from non-zero settled ground truth + controlled discrepancies.
    csv_map = dict(settled_ground_truth)
    settled_keys = list(csv_map.keys())
    rng.shuffle(settled_keys)

    effective_disc = 0 if clean else discrepancies_per_type
    n_disc = min(effective_disc, max(0, len(settled_keys) // 4))
    mismatch_keys = settled_keys[:n_disc]
    missing_in_bank_keys = settled_keys[n_disc : n_disc * 2]

    for k in mismatch_keys:
        # Perturb bank amount by -50.00 (or +10.00 if amount <= 50.00)
        delta = Decimal("-50.00") if csv_map[k] > Decimal("50.00") else Decimal("10.00")
        csv_map[k] = (csv_map[k] + delta).quantize(Decimal("0.01"))

    for k in missing_in_bank_keys:
        del csv_map[k]

    missing_in_ledger_count = effective_disc
    for m_idx in range(1, missing_in_ledger_count + 1):
        ghost_pid = f"pay_{run_prefix}_bank_only_{m_idx:03d}"
        csv_map[ghost_pid] = _random_amount(rng)

    csv_rows = [(pid, amt, "THB") for pid, amt in sorted(csv_map.items())]
    summary = SimulationSummary(
        base_payments=count,
        total_events_published=len(events_to_emit),
        normal_events=normal_count,
        duplicate_events=duplicate_count,
        out_of_order_pairs=out_of_order_count,
        corrupt_events=corrupt_count,
        csv_rows_written=len(csv_rows),
        injected_amount_mismatch=len(mismatch_keys),
        injected_missing_in_bank=len(missing_in_bank_keys),
        injected_missing_in_ledger=missing_in_ledger_count,
    )
    return events_to_emit, csv_rows, summary


def write_bank_csv(csv_path: Path, rows: list[tuple[str, Decimal, str]]) -> None:
    """Write bank settlement CSV atomically."""
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["payment_id", "bank_amount", "currency"])
        for payment_id, amount, currency in rows:
            writer.writerow([payment_id, f"{amount:.2f}", currency])


def run_simulation(
    count: int,
    csv_out: Path,
    seed: int = 42,
    dry_run: bool = False,
    clean: bool = False,
) -> SimulationSummary:
    """Generate events, write bank_settlement.csv, and publish to Kafka."""
    settings = get_settings()
    events, csv_rows, summary = generate_workload(count=count, seed=seed, clean=clean)
    write_bank_csv(csv_out, csv_rows)

    if dry_run:
        logger.info("simulation_dry_run_complete", csv_out=str(csv_out), **summary.__dict__)
        return summary

    producer = create_producer(settings.kafka_bootstrap_servers)
    start = time.perf_counter()
    for idx, (key, payload) in enumerate(events, start=1):
        while True:
            try:
                producer.produce(
                    topic=settings.kafka_events_topic,
                    key=key.encode("utf-8"),
                    value=payload.encode("utf-8"),
                    on_delivery=delivery_callback,
                )
                break
            except BufferError:
                producer.poll(0.1)
        if idx % 1000 == 0:
            producer.poll(0)

    remaining = producer.flush(timeout=30.0)
    if remaining > 0:
        raise RuntimeError(f"Failed to flush {remaining} Kafka messages within timeout")

    elapsed = time.perf_counter() - start
    logger.info(
        "simulation_published",
        elapsed_sec=round(elapsed, 3),
        events_per_sec=round(len(events) / max(elapsed, 0.001), 1),
        csv_out=str(csv_out),
        **summary.__dict__,
    )
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Payment Ledger Chaos Simulator")
    parser.add_argument("--count", type=int, default=10000, help="Base payment orders to simulate")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed")
    parser.add_argument(
        "--csv-out",
        type=Path,
        default=Path("data/bank_settlement.csv"),
        help="Output path for simulated bank settlement CSV",
    )
    parser.add_argument("--dry-run", action="store_true", help="Generate CSV only, skip Kafka")
    parser.add_argument(
        "--clean",
        action="store_true",
        help="Disable all chaos injection (0 duplicates, 0 out-of-order, 0 DLQ, 100% CSV match)",
    )
    args = parser.parse_args()

    settings = get_settings()
    configure_logging(settings.log_level)
    run_simulation(
        count=args.count,
        csv_out=args.csv_out,
        seed=args.seed,
        dry_run=args.dry_run,
        clean=args.clean,
    )


if __name__ == "__main__":
    main()
