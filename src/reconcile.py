"""SQL-aggregated Batch Reconciliation Engine comparing Ledger vs Bank Settlement CSV."""

from __future__ import annotations

import argparse
import csv
import hashlib
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from pathlib import Path
from typing import Any
from uuid import UUID

import psycopg

from src.config import get_settings
from src.domain.ledger_service import ZERO
from src.domain.schemas import CENT, SUPPORTED_CURRENCY
from src.infra.db import create_pool
from src.logging_config import configure_logging, get_logger

logger = get_logger(__name__)


class DiscrepancyType(StrEnum):
    AMOUNT_MISMATCH = "AMOUNT_MISMATCH"
    MISSING_IN_BANK = "MISSING_IN_BANK"
    MISSING_IN_LEDGER = "MISSING_IN_LEDGER"


@dataclass(frozen=True)
class DiscrepancyRecord:
    payment_id: str
    discrepancy_type: DiscrepancyType
    ledger_amount: Decimal | None
    bank_amount: Decimal | None
    diff_amount: Decimal


@dataclass(frozen=True)
class ReconciliationResult:
    run_id: UUID | None
    file_hash: str
    total_ledger: Decimal
    total_bank: Decimal
    matched_count: int
    mismatch_count: int
    discrepancies: tuple[DiscrepancyRecord, ...]


def compute_file_sha256(csv_path: Path) -> str:
    """Compute SHA-256 hex digest of a file in 64KB chunks."""
    hasher = hashlib.sha256()
    with csv_path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def load_bank_settlement_csv(csv_path: Path) -> dict[str, Decimal]:
    """Load and validate bank settlement CSV, aggregating by payment_id (non-zero net only)."""
    totals: dict[str, Decimal] = {}
    with csv_path.open("r", newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        required = {"payment_id", "bank_amount", "currency"}
        if reader.fieldnames is None or not required.issubset(set(reader.fieldnames)):
            raise ValueError(f"CSV missing required columns {sorted(required)}")

        for line_no, row in enumerate(reader, start=2):
            payment_id = (row.get("payment_id") or "").strip()
            currency = (row.get("currency") or "").strip().upper()
            raw_amount = (row.get("bank_amount") or "").strip()
            if not payment_id:
                raise ValueError(f"Line {line_no}: empty payment_id")
            if currency != SUPPORTED_CURRENCY:
                raise ValueError(f"Line {line_no}: unsupported currency '{currency}'")
            try:
                amount = Decimal(raw_amount)
            except InvalidOperation as exc:
                raise ValueError(f"Line {line_no}: invalid decimal '{raw_amount}'") from exc
            if not amount.is_finite() or amount != amount.quantize(CENT):
                # Never silently round a bank figure: a hidden 0.005 is still a discrepancy.
                raise ValueError(f"Line {line_no}: amount must be finite with <= 2 decimals")
            totals[payment_id] = totals.get(payment_id, ZERO) + amount.quantize(CENT)

    # Exclude fully netted-out (0.00) payments to match SQL HAVING SUM(signed_amount) <> 0.
    return {pid: amt for pid, amt in totals.items() if amt != ZERO}


def _parse_iso_utc(raw: str) -> datetime:
    """Parse an ISO-8601 timestamp string and normalize to UTC."""
    parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"Timestamp must be timezone-aware UTC (e.g. 2026-12-17T00:00:00Z): {raw}")
    return parsed.astimezone(UTC)


def fetch_ledger_net_positions(
    conn: psycopg.Connection[Any],
    since: datetime | None = None,
    until: datetime | None = None,
) -> dict[str, Decimal]:
    """Fetch non-zero CUSTOMER_CLEARING net balances per payment_id (optional UTC window)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT lt.payment_id, SUM(le.signed_amount) AS net_amount
            FROM ledger_transactions lt
            JOIN ledger_entries le ON le.tx_id = lt.tx_id
            WHERE le.account_id = 'CUSTOMER_CLEARING'
              AND (%(since)s::timestamptz IS NULL OR lt.event_timestamp >= %(since)s)
              AND (%(until)s::timestamptz IS NULL OR lt.event_timestamp < %(until)s)
            GROUP BY lt.payment_id
            HAVING SUM(le.signed_amount) <> 0
            """,
            {"since": since, "until": until},
        )
        rows = cur.fetchall()
    return {str(row["payment_id"]): Decimal(row["net_amount"]).quantize(CENT) for row in rows}


def compute_reconciliation(
    ledger_map: dict[str, Decimal],
    bank_map: dict[str, Decimal],
    file_hash: str,
) -> ReconciliationResult:
    """Pure comparison between ledger net positions and bank settlement net positions."""
    all_ids = sorted(set(ledger_map.keys()) | set(bank_map.keys()))
    matched = 0
    discrepancies: list[DiscrepancyRecord] = []

    for pid in all_ids:
        l_amt = ledger_map.get(pid)
        b_amt = bank_map.get(pid)
        if l_amt is not None and b_amt is not None:
            if l_amt == b_amt:
                matched += 1
            else:
                discrepancies.append(
                    DiscrepancyRecord(
                        payment_id=pid,
                        discrepancy_type=DiscrepancyType.AMOUNT_MISMATCH,
                        ledger_amount=l_amt,
                        bank_amount=b_amt,
                        diff_amount=(l_amt - b_amt).quantize(CENT),
                    )
                )
        elif l_amt is not None and b_amt is None:
            discrepancies.append(
                DiscrepancyRecord(
                    payment_id=pid,
                    discrepancy_type=DiscrepancyType.MISSING_IN_BANK,
                    ledger_amount=l_amt,
                    bank_amount=None,
                    diff_amount=l_amt,
                )
            )
        elif l_amt is None and b_amt is not None:
            discrepancies.append(
                DiscrepancyRecord(
                    payment_id=pid,
                    discrepancy_type=DiscrepancyType.MISSING_IN_LEDGER,
                    ledger_amount=None,
                    bank_amount=b_amt,
                    diff_amount=(-b_amt).quantize(CENT),
                )
            )

    total_ledger = sum(ledger_map.values(), start=ZERO).quantize(CENT)
    total_bank = sum(bank_map.values(), start=ZERO).quantize(CENT)

    return ReconciliationResult(
        run_id=None,
        file_hash=file_hash,
        total_ledger=total_ledger,
        total_bank=total_bank,
        matched_count=matched,
        mismatch_count=len(discrepancies),
        discrepancies=tuple(discrepancies),
    )


def persist_reconciliation(
    conn: psycopg.Connection[Any],
    csv_path: Path,
    result: ReconciliationResult,
) -> UUID:
    """Atomically store reconciliation_runs header and reconciliation_discrepancies rows."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO reconciliation_runs (
                file_path, file_hash, total_ledger, total_bank, matched_count, mismatch_count
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            RETURNING run_id
            """,
            (
                str(csv_path),
                result.file_hash,
                result.total_ledger,
                result.total_bank,
                result.matched_count,
                result.mismatch_count,
            ),
        )
        row = cur.fetchone()
        if row is None:
            raise RuntimeError("Failed to insert reconciliation_runs row")
        run_id: UUID = row["run_id"]

        if result.discrepancies:
            cur.executemany(
                """
                INSERT INTO reconciliation_discrepancies (
                    run_id, payment_id, discrepancy_type, ledger_amount, bank_amount, diff_amount
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                [
                    (
                        run_id,
                        d.payment_id,
                        d.discrepancy_type.value,
                        d.ledger_amount,
                        d.bank_amount,
                        d.diff_amount,
                    )
                    for d in result.discrepancies
                ],
            )
    conn.commit()
    return run_id


def run_reconciliation(
    csv_path: Path,
    dsn: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
) -> ReconciliationResult:
    """Execute end-to-end reconciliation and persist audit records."""
    if not csv_path.exists():
        raise FileNotFoundError(f"Settlement file not found: {csv_path}")
    if since is not None and until is not None and since >= until:
        raise ValueError("--since must be strictly earlier than --until")

    settings = get_settings()
    pool = create_pool(dsn or settings.postgres_dsn, min_size=1, max_size=2)
    try:
        file_hash = compute_file_sha256(csv_path)
        bank_map = load_bank_settlement_csv(csv_path)

        with pool.connection() as conn:
            ledger_map = fetch_ledger_net_positions(conn, since=since, until=until)
            computed = compute_reconciliation(ledger_map, bank_map, file_hash)
            run_id = persist_reconciliation(conn, csv_path, computed)
    finally:
        pool.close()

    by_type = {
        dtype.value: sum(1 for d in computed.discrepancies if d.discrepancy_type is dtype)
        for dtype in DiscrepancyType
    }
    logger.info(
        "reconciliation_completed",
        run_id=str(run_id),
        file_path=str(csv_path),
        file_hash=file_hash,
        total_ledger=f"{computed.total_ledger:.2f}",
        total_bank=f"{computed.total_bank:.2f}",
        matched_count=computed.matched_count,
        mismatch_count=computed.mismatch_count,
        discrepancies_by_type=by_type,
    )
    return replace(computed, run_id=run_id)


def main() -> None:
    parser = argparse.ArgumentParser(description="Ledger vs Bank Settlement Reconciliation Job")
    parser.add_argument(
        "--file",
        type=Path,
        default=Path("data/bank_settlement.csv"),
        help="Path to bank settlement CSV file",
    )
    parser.add_argument(
        "--since",
        type=str,
        default=None,
        help="Optional inclusive UTC start timestamp (e.g. 2026-12-17T00:00:00Z)",
    )
    parser.add_argument(
        "--until",
        type=str,
        default=None,
        help="Optional exclusive UTC end timestamp (e.g. 2026-12-18T00:00:00Z)",
    )
    args = parser.parse_args()

    settings = get_settings()
    configure_logging(settings.log_level)
    since_dt = _parse_iso_utc(args.since) if args.since else None
    until_dt = _parse_iso_utc(args.until) if args.until else None
    run_reconciliation(csv_path=args.file, since=since_dt, until=until_dt)


if __name__ == "__main__":
    main()
