# Power BI Gold Star Schema & Dashboard Specification

## 1. Star Schema & Cardinality

| Relationship | From Table (Many) | To Table (One) | Cardinality | Cross-Filter |
|---|---|---|---|---|
| Customer FK | `fact_orders[customer_id]` | `dim_customers[customer_id]` | `M:1` | Single |
| Merchant FK | `fact_orders[merchant_id]` | `dim_merchants[merchant_id]` | `M:1` | Single |
| Order-Payment FK | `fact_payments[order_id]` | `fact_orders[order_id]` | `1:1` | Both |

### Standalone Observability Marts
- `obs_reliability_matrix` (grain: `mode` x `pillar`)
- `obs_reconciliation_ledger` (grain: `mode` x `domain`)
- `obs_pipeline_sla_runs` (grain: `run_id`)
- `quarantine_events` (grain: `domain` x `record_id`)

---

## 2. Three-Page Executive Reliability + Revenue Dashboard

1. **Page 1 — Executive Reliability Scorecard**
   - KPI Cards: `Overall Reliability Score (%)`, `Freshness SLA Compliance (%)`, `Zero Raw PII Compliance`, `Reconciliation Variance ($)`.
   - Clustered Bar Chart: 6-Pillar scores by pipeline mode (`batch_unvalidated` vs `batch_medallion_dq` vs `realtime_microbatch_streaming`).
   - Run Ledger Table: `obs_pipeline_sla_runs` with conditional formatting on `circuit_breaker_tripped`.

2. **Page 2 — Financial Reconciliation & Quarantine Triage**
   - KPI Cards: `Quarantined Events`, `Quarantine Rate (%)`, `Reconciliation Row Variance`.
   - Waterfall / Stacked Breakdown: Source -> Gold + Quarantine + Deduped parity across `orders` and `payments`.
   - Drill-through Table: `quarantine_events` grouped by `failed_pillar` and `quarantine_reason`.

3. **Page 3 — Clean Gold Revenue & Payment Analytics**
   - KPI Cards: `Net Revenue (USD)`, `Settled Payment Volume (USD)`.
   - Revenue by Merchant Category (`dim_merchants[category]`) and Customer Segment (`dim_customers[segment]`).
   - Payment Method Mix (`fact_payments[payment_method]`) & Currency distribution.
