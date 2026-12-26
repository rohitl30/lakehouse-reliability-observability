"""6-Pillar Data Quality & Privacy Observability Engine (PySpark)."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.generator import (
    VALID_CURRENCIES,
    VALID_ORDER_STATUSES,
    VALID_PAYMENT_STATUSES,
)

PII_PATTERNS = {
    "email": r"@",
    "customer_email": r"@",
    "phone": r"^\+1-\d{3}-\d{3}-\d{4}$",
    "ssn_last4": r"^\d{4}$",
    "card_token": r"^4111\d{12}$",
}


@dataclass
class PillarMetric:
    """Single reliability pillar measurement."""

    pillar: str
    score_pct: float
    passed_records: int
    total_records: int
    sla_threshold_pct: float
    sla_passed: bool
    details: str


def scan_pii_leakage(df: DataFrame) -> tuple[bool, int, dict[str, int]]:
    """Scan a Spark DataFrame for any unmasked raw PII values.

    Returns (zero_raw_pii, total_leaked_cells, per_column_leaks).
    """
    per_col: dict[str, int] = {}
    total_leaks = 0
    for col_name, pattern in PII_PATTERNS.items():
        if col_name in df.columns:
            leaks = df.filter(F.col(col_name).isNotNull() & F.col(col_name).rlike(pattern)).count()
            per_col[col_name] = int(leaks)
            total_leaks += int(leaks)
    return (total_leaks == 0), total_leaks, per_col


def compute_six_pillar_matrix(
    *,
    mode: str,
    bronze_orders: DataFrame,
    bronze_payments: DataFrame,
    gold_orders: DataFrame,
    gold_payments: DataFrame,
    dim_customers: DataFrame,
    dim_merchants: DataFrame,
    quarantine_orders: DataFrame,
    quarantine_payments: DataFrame,
    reconciliation_parity_pct: float,
    freshness_p50_sec: float,
    freshness_p95_sec: float,
    freshness_sla_pct: float,
    sla_threshold_pct: float = 95.0,
) -> list[PillarMetric]:
    """Evaluate all 6 reliability pillars on the Gold layer + observability telemetry."""
    total_gold_orders = gold_orders.count()
    total_gold_payments = gold_payments.count()
    total_gold = total_gold_orders + total_gold_payments

    # 1. Completeness (Gold required IDs + timestamps non-null)
    complete_orders = gold_orders.filter(
        F.col("order_id").isNotNull()
        & F.col("customer_id").isNotNull()
        & F.col("merchant_id").isNotNull()
        & F.col("event_ts").isNotNull()
    ).count()
    complete_payments = gold_payments.filter(
        F.col("payment_id").isNotNull()
        & F.col("order_id").isNotNull()
        & F.col("event_ts").isNotNull()
    ).count()
    complete_total = complete_orders + complete_payments
    completeness_pct = (complete_total / total_gold * 100.0) if total_gold > 0 else 0.0

    # 2. Freshness (SLA compliance % + P50/P95 lag)
    freshness_pct = freshness_sla_pct

    # 3. Accuracy (valid amounts, currencies, statuses in Gold)
    accurate_orders = gold_orders.filter(
        F.col("order_amount").isNotNull()
        & (F.col("order_amount") > 0.0)
        & (F.col("order_amount") <= 100000.0)
        & F.col("currency").isin(VALID_CURRENCIES)
        & F.col("order_status").isin(VALID_ORDER_STATUSES)
    ).count()
    accurate_payments = gold_payments.filter(
        F.col("authorized_amount").isNotNull()
        & (F.col("authorized_amount") > 0.0)
        & (F.col("authorized_amount") <= 100000.0)
        & F.col("currency").isin(VALID_CURRENCIES)
        & F.col("payment_status").isin(VALID_PAYMENT_STATUSES)
    ).count()
    accurate_total = accurate_orders + accurate_payments
    accuracy_pct = (accurate_total / total_gold * 100.0) if total_gold > 0 else 0.0

    # 4. Privacy (zero raw PII in Gold customers, orders, payments)
    cust_clean, cust_leaks, _ = scan_pii_leakage(dim_customers)
    ord_clean, ord_leaks, _ = scan_pii_leakage(gold_orders)
    pay_clean, pay_leaks, _ = scan_pii_leakage(gold_payments)
    total_pii_leaks = cust_leaks + ord_leaks + pay_leaks
    zero_pii = cust_clean and ord_clean and pay_clean
    privacy_checked = dim_customers.count() + total_gold
    privacy_pct = (
        100.0 if zero_pii else max(0.0, (1.0 - total_pii_leaks / max(1, privacy_checked)) * 100.0)
    )

    # 5. Integrity (PK uniqueness + FK referential integrity in Gold)
    unique_orders = gold_orders.select("order_id").distinct().count()
    unique_payments = gold_payments.select("payment_id").distinct().count()
    dup_penalty = (total_gold_orders - unique_orders) + (total_gold_payments - unique_payments)

    valid_cust_fk = (
        gold_orders.join(dim_customers.select("customer_id"), on="customer_id", how="inner")
        .join(dim_merchants.select("merchant_id"), on="merchant_id", how="inner")
        .count()
    )
    valid_pay_fk = gold_payments.join(
        gold_orders.select("order_id").distinct(), on="order_id", how="inner"
    ).count()
    integrity_passed = max(0, (valid_cust_fk + valid_pay_fk) - dup_penalty)
    integrity_pct = (integrity_passed / total_gold * 100.0) if total_gold > 0 else 0.0

    # 6. Reconciliation (Row & Financial Dollar Parity)
    recon_pct = reconciliation_parity_pct

    return [
        PillarMetric(
            pillar="Completeness",
            score_pct=round(completeness_pct, 2),
            passed_records=complete_total,
            total_records=total_gold,
            sla_threshold_pct=sla_threshold_pct,
            sla_passed=completeness_pct >= sla_threshold_pct,
            details=f"{complete_total}/{total_gold} Gold records have non-null PK/FK/timestamps",
        ),
        PillarMetric(
            pillar="Freshness",
            score_pct=round(freshness_pct, 2),
            passed_records=int(round(total_gold * freshness_pct / 100.0)),
            total_records=total_gold,
            sla_threshold_pct=sla_threshold_pct,
            sla_passed=freshness_pct >= sla_threshold_pct,
            details=f"P50 lag={freshness_p50_sec:.2f}s, P95 lag={freshness_p95_sec:.2f}s",
        ),
        PillarMetric(
            pillar="Accuracy",
            score_pct=round(accuracy_pct, 2),
            passed_records=accurate_total,
            total_records=total_gold,
            sla_threshold_pct=sla_threshold_pct,
            sla_passed=accuracy_pct >= sla_threshold_pct,
            details=f"{accurate_total}/{total_gold} Gold records pass range & enum contracts",
        ),
        PillarMetric(
            pillar="Privacy",
            score_pct=round(privacy_pct, 2),
            passed_records=max(0, privacy_checked - total_pii_leaks),
            total_records=privacy_checked,
            sla_threshold_pct=100.0,
            sla_passed=zero_pii,
            details=f"zero_raw_pii_in_silver={zero_pii}, raw_pii_leaks={total_pii_leaks}",
        ),
        PillarMetric(
            pillar="Integrity",
            score_pct=round(integrity_pct, 2),
            passed_records=integrity_passed,
            total_records=total_gold,
            sla_threshold_pct=sla_threshold_pct,
            sla_passed=integrity_pct >= sla_threshold_pct,
            details=(
                f"PK duplicates={dup_penalty}, "
                f"valid FK joins={valid_cust_fk + valid_pay_fk}/{total_gold}"
            ),
        ),
        PillarMetric(
            pillar="Reconciliation",
            score_pct=round(recon_pct, 2),
            passed_records=total_gold,
            total_records=total_gold,
            sla_threshold_pct=99.9,
            sla_passed=recon_pct >= 99.9,
            details=f"Mode={mode} row & financial parity={recon_pct:.2f}%",
        ),
    ]
