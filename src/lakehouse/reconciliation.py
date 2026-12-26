"""Financial & Row-Count Reconciliation Engine (Source == Gold + Quarantine + Deduped)."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass
class ReconciliationResult:
    """Exact row-count and financial amount parity ledger."""

    mode: str
    domain: str
    source_rows: int
    gold_rows: int
    quarantine_rows: int
    deduped_rows: int
    row_variance: int
    source_amount: float
    gold_amount: float
    quarantine_amount: float
    deduped_amount: float
    amount_variance: float
    settlement_drift_rows: int
    settlement_drift_amount: float
    parity_pct: float
    is_reconciled: bool


def _sum_amount(df: DataFrame, col_name: str) -> float:
    row = df.agg(F.coalesce(F.sum(F.col(col_name)), F.lit(0.0)).alias("total")).collect()[0]
    return round(float(row["total"]), 2)


def reconcile_orders(
    *,
    mode: str,
    bronze_orders: DataFrame,
    gold_orders: DataFrame,
    quarantine_orders: DataFrame,
    deduped_orders: DataFrame,
) -> ReconciliationResult:
    """Verify exact row-count and SUM(order_amount) parity for orders."""
    src_rows = bronze_orders.count()
    gld_rows = gold_orders.count()
    qrn_rows = quarantine_orders.count()
    dup_rows = deduped_orders.count()
    row_var = src_rows - (gld_rows + qrn_rows + dup_rows)

    src_amt = _sum_amount(bronze_orders, "order_amount")
    gld_amt = _sum_amount(gold_orders, "order_amount")
    qrn_amt = _sum_amount(quarantine_orders, "order_amount")
    dup_amt = _sum_amount(deduped_orders, "order_amount")
    amt_var = round(src_amt - (gld_amt + qrn_amt + dup_amt), 2)

    parity = 100.0
    if src_rows > 0:
        row_parity = max(0.0, 1.0 - abs(row_var) / src_rows) * 100.0
        amt_parity = max(0.0, 1.0 - abs(amt_var) / max(1.0, abs(src_amt))) * 100.0
        parity = round(min(row_parity, amt_parity), 4)

    return ReconciliationResult(
        mode=mode,
        domain="orders",
        source_rows=src_rows,
        gold_rows=gld_rows,
        quarantine_rows=qrn_rows,
        deduped_rows=dup_rows,
        row_variance=row_var,
        source_amount=src_amt,
        gold_amount=gld_amt,
        quarantine_amount=qrn_amt,
        deduped_amount=dup_amt,
        amount_variance=amt_var,
        settlement_drift_rows=0,
        settlement_drift_amount=0.0,
        parity_pct=parity,
        is_reconciled=(row_var == 0 and abs(amt_var) < 0.01),
    )


def reconcile_payments(
    *,
    mode: str,
    bronze_payments: DataFrame,
    gold_payments: DataFrame,
    quarantine_payments: DataFrame,
    deduped_payments: DataFrame,
) -> ReconciliationResult:
    """Verify exact row-count, authorized_amount parity, and settlement drift for payments."""
    src_rows = bronze_payments.count()
    gld_rows = gold_payments.count()
    qrn_rows = quarantine_payments.count()
    dup_rows = deduped_payments.count()
    row_var = src_rows - (gld_rows + qrn_rows + dup_rows)

    src_amt = _sum_amount(bronze_payments, "authorized_amount")
    gld_amt = _sum_amount(gold_payments, "authorized_amount")
    qrn_amt = _sum_amount(quarantine_payments, "authorized_amount")
    dup_amt = _sum_amount(deduped_payments, "authorized_amount")
    amt_var = round(src_amt - (gld_amt + qrn_amt + dup_amt), 2)

    drift_df = gold_payments.filter(
        F.abs(F.col("authorized_amount") - F.col("settled_amount")) >= 0.01
    )
    drift_rows = drift_df.count()
    drift_amt_row = drift_df.agg(
        F.coalesce(
            F.sum(F.abs(F.col("authorized_amount") - F.col("settled_amount"))), F.lit(0.0)
        ).alias("drift")
    ).collect()[0]
    drift_amt = round(float(drift_amt_row["drift"]), 2)

    # In unvalidated mode, unquarantined settlement drift lowers reconciliation parity
    parity = 100.0
    if src_rows > 0:
        row_parity = max(0.0, 1.0 - abs(row_var) / src_rows) * 100.0
        amt_parity = max(0.0, 1.0 - abs(amt_var) / max(1.0, abs(src_amt))) * 100.0
        drift_penalty = (drift_rows / max(1, gld_rows)) * 100.0
        parity = round(max(0.0, min(row_parity, amt_parity) - drift_penalty), 2)

    return ReconciliationResult(
        mode=mode,
        domain="payments",
        source_rows=src_rows,
        gold_rows=gld_rows,
        quarantine_rows=qrn_rows,
        deduped_rows=dup_rows,
        row_variance=row_var,
        source_amount=src_amt,
        gold_amount=gld_amt,
        quarantine_amount=qrn_amt,
        deduped_amount=dup_amt,
        amount_variance=amt_var,
        settlement_drift_rows=drift_rows,
        settlement_drift_amount=drift_amt,
        parity_pct=parity,
        is_reconciled=(row_var == 0 and abs(amt_var) < 0.01 and drift_rows == 0),
    )
