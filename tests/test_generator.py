"""Tests for the multi-domain synthetic event stream generator."""

from __future__ import annotations

from lakehouse.config import GeneratorConfig
from lakehouse.generator import generate_lakehouse_streams


def test_generator_scale_and_determinism() -> None:
    cfg = GeneratorConfig()
    ds1 = generate_lakehouse_streams(cfg)
    ds2 = generate_lakehouse_streams(cfg)

    assert ds1.total_records >= 25000
    assert ds1.orders.equals(ds2.orders)
    assert ds1.payments.equals(ds2.payments)


def test_generator_controlled_faults_present() -> None:
    ds = generate_lakehouse_streams(GeneratorConfig())
    order_faults = set(ds.orders["injected_fault"].unique())
    payment_faults = set(ds.payments["injected_fault"].unique())

    assert "COMPLETENESS_NULL_ID" in order_faults
    assert "COMPLETENESS_MISSING_TS" in order_faults
    assert "ACCURACY_OUT_OF_RANGE_AMOUNT" in order_faults
    assert "ACCURACY_INVALID_ENUM" in order_faults
    assert "INTEGRITY_ORPHAN_FK" in order_faults
    assert "FRESHNESS_LATE_EVENT" in order_faults
    assert "IDEMPOTENCY_DUPLICATE_RETRY" in order_faults

    assert "RECONCILIATION_SETTLEMENT_DRIFT" in payment_faults
    assert "INTEGRITY_ORPHAN_ORDER_FK" in payment_faults

    # Raw PII present in Bronze
    assert ds.customers["email"].str.contains("@").all()
    assert ds.orders["card_token"].str.startswith("4111").all()
