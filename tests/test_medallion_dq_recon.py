"""Tests for PySpark Medallion transforms, 6-Pillar DQ, PII masking, and Reconciliation."""

from __future__ import annotations

import pytest
from pyspark.sql import SparkSession

from lakehouse.config import GeneratorConfig, SparkConfig
from lakehouse.dq import scan_pii_leakage
from lakehouse.generator import generate_lakehouse_streams
from lakehouse.medallion import run_medallion_pipeline
from lakehouse.spark_session import get_spark_session


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    return get_spark_session(SparkConfig(app_name="lakehouse-test", shuffle_partitions=2))


@pytest.fixture(scope="module")
def small_dataset():
    cfg = GeneratorConfig(
        seed=42,
        num_customers=300,
        num_merchants=40,
        num_orders=1500,
        num_payments=1500,
    )
    return generate_lakehouse_streams(cfg)


def test_unvalidated_mode_exposes_dq_and_pii_failures(spark: SparkSession, small_dataset) -> None:
    out = run_medallion_pipeline(
        spark, small_dataset, mode="batch_unvalidated", batch_id="TEST-UNV"
    )
    pillars = {p.pillar: p for p in out.pillars}

    assert pillars["Privacy"].score_pct < 100.0
    assert not pillars["Privacy"].sla_passed
    assert pillars["Completeness"].score_pct < 100.0
    assert pillars["Accuracy"].score_pct < 100.0
    assert pillars["Integrity"].score_pct < 100.0
    assert pillars["Reconciliation"].score_pct < 100.0


def test_batch_medallion_dq_and_reconciliation_parity(spark: SparkSession, small_dataset) -> None:
    out = run_medallion_pipeline(
        spark, small_dataset, mode="batch_medallion_dq", batch_id="TEST-BATCH"
    )
    pillars = {p.pillar: p for p in out.pillars}

    # Zero raw PII leakage
    for df in (out.dim_customers, out.fact_orders, out.fact_payments):
        clean, leaks, _ = scan_pii_leakage(df)
        assert clean
        assert leaks == 0

    assert pillars["Privacy"].score_pct == 100.0
    assert pillars["Completeness"].score_pct == 100.0
    assert pillars["Accuracy"].score_pct == 100.0
    assert pillars["Integrity"].score_pct == 100.0
    assert pillars["Reconciliation"].score_pct == 100.0

    # Exact row & dollar reconciliation parity
    assert out.order_reconciliation.row_variance == 0
    assert abs(out.order_reconciliation.amount_variance) < 0.01
    assert out.order_reconciliation.is_reconciled

    assert out.payment_reconciliation.row_variance == 0
    assert abs(out.payment_reconciliation.amount_variance) < 0.01
    assert out.payment_reconciliation.settlement_drift_rows == 0
    assert out.payment_reconciliation.is_reconciled

    assert out.quarantine_events.count() > 0


def test_realtime_microbatch_streaming_mode(spark: SparkSession, small_dataset) -> None:
    out = run_medallion_pipeline(
        spark,
        small_dataset,
        mode="realtime_microbatch_streaming",
        batch_id="TEST-RT",
        microbatch_count=4,
    )
    pillars = {p.pillar: p for p in out.pillars}

    assert pillars["Privacy"].score_pct == 100.0
    assert pillars["Completeness"].score_pct == 100.0
    assert pillars["Accuracy"].score_pct == 100.0
    assert pillars["Integrity"].score_pct == 100.0
    assert out.order_reconciliation.row_variance == 0
    assert abs(out.order_reconciliation.amount_variance) < 0.01
    assert out.payment_reconciliation.row_variance == 0
    assert abs(out.payment_reconciliation.amount_variance) < 0.01
