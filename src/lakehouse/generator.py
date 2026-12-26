"""Multi-domain synthetic e-commerce and fintech event generator with controlled DQ faults."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import numpy as np
import pandas as pd

from lakehouse.config import GeneratorConfig

VALID_CURRENCIES = ["USD", "EUR", "GBP", "CAD"]
VALID_ORDER_STATUSES = ["COMPLETED", "PENDING", "CANCELLED", "REFUNDED"]
VALID_PAYMENT_METHODS = ["CARD", "ACH", "WIRE", "WALLET"]
VALID_PAYMENT_STATUSES = ["SETTLED", "AUTHORIZED", "FAILED", "CHARGEBACK"]
COUNTRIES = ["US", "CA", "UK", "DE", "IN"]
SEGMENTS = ["Enterprise", "SMB", "Consumer"]
CATEGORIES = ["Electronics", "SaaS", "Retail", "Travel", "Grocery", "Fintech"]
RISK_TIERS = ["Low", "Medium", "High"]


@dataclass
class GeneratedDataset:
    """Container for generated multi-domain raw event streams."""

    customers: pd.DataFrame
    merchants: pd.DataFrame
    orders: pd.DataFrame
    payments: pd.DataFrame

    @property
    def total_records(self) -> int:
        return len(self.customers) + len(self.merchants) + len(self.orders) + len(self.payments)


def generate_lakehouse_streams(config: GeneratorConfig | None = None) -> GeneratedDataset:
    """Generate deterministic multi-domain streams with realistic, controlled DQ faults."""
    cfg = config or GeneratorConfig()
    rng = np.random.default_rng(cfg.seed)
    base_time = datetime(2026, 3, 1, 8, 0, 0, tzinfo=UTC)

    # 1. Customers
    cust_ids = [f"CUST-{i:05d}" for i in range(1, cfg.num_customers + 1)]
    cust_created = [
        (base_time - timedelta(days=int(rng.integers(1, 365)))).isoformat()
        for _ in range(cfg.num_customers)
    ]
    customers = pd.DataFrame(
        {
            "customer_id": cust_ids,
            "full_name": [f"Customer {i}" for i in range(1, cfg.num_customers + 1)],
            "email": [f"customer{i}@fintech-demo.io" for i in range(1, cfg.num_customers + 1)],
            "phone": [
                f"+1-555-{int(rng.integers(100, 999)):03d}-{int(rng.integers(1000, 9999)):04d}"
                for _ in range(cfg.num_customers)
            ],
            "ssn_last4": [f"{int(rng.integers(1000, 9999)):04d}" for _ in range(cfg.num_customers)],
            "country": rng.choice(COUNTRIES, size=cfg.num_customers).tolist(),
            "segment": rng.choice(SEGMENTS, size=cfg.num_customers, p=[0.15, 0.35, 0.50]).tolist(),
            "created_at": cust_created,
            "event_ts": cust_created,
        }
    )

    # 2. Merchants
    merch_ids = [f"MERCH-{i:04d}" for i in range(1, cfg.num_merchants + 1)]
    merch_created = [
        (base_time - timedelta(days=int(rng.integers(30, 720)))).isoformat()
        for _ in range(cfg.num_merchants)
    ]
    merchants = pd.DataFrame(
        {
            "merchant_id": merch_ids,
            "merchant_name": [f"Merchant {i} Corp" for i in range(1, cfg.num_merchants + 1)],
            "category": rng.choice(CATEGORIES, size=cfg.num_merchants).tolist(),
            "risk_tier": rng.choice(
                RISK_TIERS, size=cfg.num_merchants, p=[0.70, 0.22, 0.08]
            ).tolist(),
            "country": rng.choice(COUNTRIES, size=cfg.num_merchants).tolist(),
            "event_ts": merch_created,
        }
    )

    # 3. Orders (with controlled faults)
    n_orders = cfg.num_orders
    order_ids = [f"ORD-{i:06d}" for i in range(1, n_orders + 1)]
    order_cust_ids = rng.choice(cust_ids, size=n_orders).tolist()
    order_merch_ids = rng.choice(merch_ids, size=n_orders).tolist()
    order_amounts = np.round(rng.uniform(12.50, 2450.00, size=n_orders), 2).tolist()
    order_currencies = rng.choice(
        VALID_CURRENCIES, size=n_orders, p=[0.72, 0.14, 0.08, 0.06]
    ).tolist()
    order_statuses = rng.choice(
        VALID_ORDER_STATUSES, size=n_orders, p=[0.78, 0.10, 0.07, 0.05]
    ).tolist()

    # Spread events across 60 minutes for realistic micro-batch/batch windowing
    offsets_sec = rng.integers(0, 3600, size=n_orders)
    event_dts = [base_time + timedelta(seconds=int(s)) for s in offsets_sec]
    ingested_dts = [dt + timedelta(seconds=int(rng.integers(1, 5))) for dt in event_dts]

    order_emails = [f"{cid.lower()}@fintech-demo.io" for cid in order_cust_ids]
    card_tokens = [
        f"4111{int(rng.integers(1000, 9999)):04d}"
        f"{int(rng.integers(1000, 9999)):04d}"
        f"{int(rng.integers(1000, 9999)):04d}"
        for _ in range(n_orders)
    ]
    fault_tags = ["NONE"] * n_orders

    rates = cfg.fault_rates
    indices = np.arange(n_orders)
    rng.shuffle(indices)

    def _take_slice(start: int, rate: float) -> tuple[np.ndarray, int]:
        count = max(1, int(round(n_orders * rate)))
        return indices[start : start + count], start + count

    cursor = 0
    null_id_idx, cursor = _take_slice(cursor, rates.null_required_id)
    missing_ts_idx, cursor = _take_slice(cursor, rates.missing_timestamp)
    bad_amt_idx, cursor = _take_slice(cursor, rates.out_of_range_amount)
    bad_enum_idx, cursor = _take_slice(cursor, rates.invalid_currency_or_status)
    orphan_fk_idx, cursor = _take_slice(cursor, rates.orphan_foreign_key)
    late_idx, cursor = _take_slice(cursor, rates.late_arriving_event)
    dup_source_idx, cursor = _take_slice(cursor, rates.duplicate_retry)

    for idx in null_id_idx:
        if idx % 2 == 0:
            order_ids[idx] = None
        else:
            order_cust_ids[idx] = None
        fault_tags[idx] = "COMPLETENESS_NULL_ID"

    event_ts_strs: list[str | None] = [dt.isoformat() for dt in event_dts]
    ingested_ts_strs: list[str] = [dt.isoformat() for dt in ingested_dts]

    for idx in missing_ts_idx:
        event_ts_strs[idx] = None
        fault_tags[idx] = "COMPLETENESS_MISSING_TS"

    for idx in bad_amt_idx:
        if idx % 2 == 0:
            order_amounts[idx] = round(float(-rng.uniform(5.0, 250.0)), 2)
        else:
            order_amounts[idx] = round(float(rng.uniform(125000.0, 350000.0)), 2)
        fault_tags[idx] = "ACCURACY_OUT_OF_RANGE_AMOUNT"

    for idx in bad_enum_idx:
        if idx % 2 == 0:
            order_currencies[idx] = "XXX"
        else:
            order_statuses[idx] = "INVALID_STATUS"
        fault_tags[idx] = "ACCURACY_INVALID_ENUM"

    for idx in orphan_fk_idx:
        if idx % 2 == 0:
            order_cust_ids[idx] = "CUST-99999"
        else:
            order_merch_ids[idx] = "MERCH-9999"
        fault_tags[idx] = "INTEGRITY_ORPHAN_FK"

    for idx in late_idx:
        # Arrives 15-45 minutes late relative to event_ts
        late_ingested = event_dts[idx] + timedelta(seconds=int(rng.integers(900, 2700)))
        ingested_ts_strs[idx] = late_ingested.isoformat()
        fault_tags[idx] = "FRESHNESS_LATE_EVENT"

    orders_df = pd.DataFrame(
        {
            "order_id": order_ids,
            "customer_id": order_cust_ids,
            "merchant_id": order_merch_ids,
            "order_amount": order_amounts,
            "currency": order_currencies,
            "order_status": order_statuses,
            "customer_email": order_emails,
            "card_token": card_tokens,
            "event_ts": event_ts_strs,
            "ingested_ts": ingested_ts_strs,
            "injected_fault": fault_tags,
        }
    )

    # Inject duplicate retry rows (same order_id, slightly newer ingested_ts)
    dup_rows = orders_df.iloc[dup_source_idx].copy()
    dup_rows = dup_rows[dup_rows["order_id"].notna()].copy()
    dup_rows["ingested_ts"] = [
        (datetime.fromisoformat(ts) + timedelta(seconds=12)).isoformat()
        for ts in dup_rows["ingested_ts"]
    ]
    dup_rows["injected_fault"] = "IDEMPOTENCY_DUPLICATE_RETRY"
    orders_full = pd.concat([orders_df, dup_rows], ignore_index=True)

    # 4. Payments (1:1 with base orders + controlled settlement mismatches & orphan FKs)
    n_payments = cfg.num_payments
    pay_ids = [f"PAY-{i:06d}" for i in range(1, n_payments + 1)]
    pay_order_ids = [f"ORD-{i:06d}" for i in range(1, n_payments + 1)]
    pay_methods = rng.choice(VALID_PAYMENT_METHODS, size=n_payments, p=[0.65, 0.20, 0.05, 0.10])
    pay_statuses = rng.choice(VALID_PAYMENT_STATUSES, size=n_payments, p=[0.84, 0.08, 0.06, 0.02])
    auth_amounts = np.array(order_amounts[:n_payments], dtype=float)
    settled_amounts = auth_amounts.copy()
    pay_currencies = order_currencies[:n_payments]
    pay_event_ts = event_ts_strs[:n_payments]
    pay_ingested_ts = ingested_ts_strs[:n_payments]
    pay_cards = card_tokens[:n_payments]
    pay_faults = ["NONE"] * n_payments

    pay_indices = np.arange(n_payments)
    rng.shuffle(pay_indices)
    mismatch_count = max(1, int(round(n_payments * rates.payment_settlement_mismatch)))
    orphan_pay_count = max(1, int(round(n_payments * rates.orphan_foreign_key)))

    for idx in pay_indices[:mismatch_count]:
        # Drift settled_amount by $1.50 - $45.00
        drift = round(float(rng.uniform(1.50, 45.00)), 2)
        settled_amounts[idx] = round(max(0.01, float(settled_amounts[idx]) - drift), 2)
        pay_faults[idx] = "RECONCILIATION_SETTLEMENT_DRIFT"

    for idx in pay_indices[mismatch_count : mismatch_count + orphan_pay_count]:
        pay_order_ids[idx] = "ORD-999999"
        pay_faults[idx] = "INTEGRITY_ORPHAN_ORDER_FK"

    payments_df = pd.DataFrame(
        {
            "payment_id": pay_ids,
            "order_id": pay_order_ids,
            "payment_method": pay_methods.tolist(),
            "authorized_amount": np.round(auth_amounts, 2).tolist(),
            "settled_amount": np.round(settled_amounts, 2).tolist(),
            "currency": pay_currencies,
            "payment_status": pay_statuses.tolist(),
            "card_token": pay_cards,
            "event_ts": pay_event_ts,
            "ingested_ts": pay_ingested_ts,
            "injected_fault": pay_faults,
        }
    )

    return GeneratedDataset(
        customers=customers,
        merchants=merchants,
        orders=orders_full,
        payments=payments_df,
    )
