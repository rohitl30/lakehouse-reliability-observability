# Lakehouse Reliability & Observability Control Plane

A distributed **PySpark Medallion Lakehouse** (`Bronze -> Silver -> Gold`) with automated **6-Pillar Data Quality**, **SHA-256 PII Masking & Leak Detection**, **Exact Financial & Row-Count Reconciliation**, **Batch vs. Real-Time Micro-Batch Benchmarking**, **Declarative DAG Orchestration**, **FastAPI Telemetry**, and **Power BI / Tableau BI Marts**.

---

## Architecture Overview

```
  Multi-Domain Streams (26,550 events: customers, merchants, orders, payments)
                                    │
                                    ▼
  ┌──────────────────────────────────────────────────────────────────────┐
  │ BRONZE LAYER (Immutable Raw + _ingested_at, _batch_id, _source_file) │
  └──────────────────────────────────────────────────────────────────────┘
                                    │
          ┌─────────────────────────┴─────────────────────────┐
          ▼                                                   ▼
  ┌──────────────────────────┐                   ┌──────────────────────────┐
  │ SILVER LAYER (Validated) │                   │ QUARANTINE ROUTER        │
  │ • Window Dedup (PK)      │                   │ • failed_pillar          │
  │ • SHA-256 PII Masking    │                   │ • quarantine_reason      │
  │ • zero_raw_pii_in_silver │                   │ • Preserves $ for audit  │
  └──────────────────────────┘                   └──────────────────────────┘
          │                                                   │
          └─────────────────────────┬─────────────────────────┘
                                    ▼
  ┌──────────────────────────────────────────────────────────────────────┐
  │ GOLD STAR SCHEMA + OBSERVABILITY MARTS (Parquet / CSV / BI)          │
  │ • Facts & Dims: fact_orders, fact_payments, dim_customers,           │
  │                 dim_merchants                                        │
  │ • Observability: obs_reliability_matrix, obs_reconciliation_ledger,  │
  │                  obs_pipeline_sla_runs, quarantine_events            │
  └──────────────────────────────────────────────────────────────────────┘
```

---

## KPIs & What We Measured

We evaluated **26,550 synthetic e-commerce & fintech events** (`2,000` customers, `250` merchants, `12,300` orders including `300` duplicate retries, and `12,000` payments) with controlled data-quality faults across three execution modes on **PySpark 3.5.10 (`local[*]`)**:

1. **`batch_unvalidated`**: Raw Bronze-to-Gold pass-through with no deduplication, no PII masking, and no quarantine gate.
2. **`batch_medallion_dq`**: Scheduled hourly batch Medallion pipeline with PySpark `Window` deduplication, SHA-256 PII hashing, and 6-pillar DQ quarantine routing.
3. **`realtime_microbatch_streaming`**: Chronological 6-window micro-batch streaming with stateful cross-batch deduplication and watermarked late-event handling.

| Pillar | Definition & Contract | SLA Target |
|---|---|---|
| **Completeness** | Non-null required PKs, FKs, and `event_ts` in Gold | `>= 95.0%` |
| **Freshness** | P50/P95 event-to-Gold lag & % within mode SLA (`300s` batch / `60s` real-time) | `>= 95.0%` |
| **Accuracy** | `0 < amount <= 100,000` and valid currency/status enums | `>= 95.0%` |
| **Privacy** | Automated regex leak scan (`zero_raw_pii_in_silver`) across PII fields | `100.0%` |
| **Integrity** | PK uniqueness + valid FK joins to `dim_customers`, `dim_merchants`, `fact_orders` | `>= 95.0%` |
| **Reconciliation** | Exact `Source == Gold + Quarantine + Deduped` row & `$` parity + `0` settlement drift | `>= 99.9%` |

---

## Results & Comparative Analysis

### 1. 6-Pillar Reliability Matrix

| Pillar | `batch_unvalidated` | `batch_medallion_dq` | `realtime_microbatch_streaming` |
|---|---:|---:|---:|
| **Completeness** | 98.62% | **100.00%** | **100.00%** |
| **Freshness** | 0.00% | 0.00% | **97.05%** |
| **Accuracy** | 97.77% | **100.00%** | **100.00%** |
| **Privacy** | 0.00% (`42,600` leaks) | **100.00%** (`0` leaks) | **100.00%** (`0` leaks) |
| **Integrity** | 96.70% (`369` dups) | **100.00%** (`0` dups) | **100.00%** (`0` dups) |
| **Reconciliation** | 99.25% (`180` drift rows) | **100.00%** (`$0.00` var) | **100.00%** (`$0.00` var) |
| **Overall Score** | **65.39%** (FAIL) | **83.33%** (Freshness FAIL) | **99.51%** (PASS) |

![6-Pillar Reliability Matrix Scorecard](docs/assets/reliability_matrix_scorecard.png)

### 2. Batch vs. Real-Time Micro-Batch Trade-Offs

| Metric | `batch_unvalidated` | `batch_medallion_dq` | `realtime_microbatch_streaming` |
|---|---:|---:|---:|
| **Throughput (rec/s)** | 1,233.01 | **1,296.77** | 141.90 |
| **Run Duration (s)** | 21.533 | **20.474** | 187.101 |
| **Cycle Latency P50 / P95 (ms)** | 21,532.63 / 21,532.63 | **20,473.98 / 20,473.98** | 33,071.28 / 33,406.33 |
| **Freshness Lag P50 / P95 (s)** | 4,345.53 / 5,962.53 | 4,344.47 / 5,961.47 | **34.18 / 35.18** |
| **Freshness SLA Compliance** | 0.00% | 0.00% | **97.05%** |
| **Quarantine Rate** | 0.00% | 6.91% (`1,679` rows) | 6.98% (`1,697` rows) |

> **Key Takeaway:** Hourly batch (`batch_medallion_dq`) achieves **9.1x higher throughput** (`1,296.77` vs. `141.90` rec/s) than 6-window micro-batching in local Spark, but suffers **~72-minute P50 freshness lag** (`4,344.47s`). Real-time micro-batching cuts P50 freshness lag by **99.21%** (`34.18s`), meeting the 60s SLA for **97.05%** of events (excluding the ~3% late-arriving stream faults). Note: `batch_unvalidated` ran first on a cold JVM, accounting for its slightly slower runtime than `batch_medallion_dq`.

![Batch vs. Real-Time Micro-Batch Trade-Offs](docs/assets/batch_vs_realtime_tradeoff.png)

### 3. Financial & Row-Count Reconciliation Parity

Every dollar and every row entering Bronze is accounted for to the cent (`$0.00` variance) in both validated modes:

| Mode | Domain | Source Rows | Gold Clean | Quarantine | Deduped | Row Var | Source Amount ($) | Gold Amount ($) | Quarantine ($) | Deduped ($) | Amt Var ($) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `batch_unvalidated` | `orders` | 12,300 | 12,300 | 0 | 0 | **0** | 37,838,253.37 | 37,838,253.37 | 0.00 | 0.00 | **0.00** |
| `batch_unvalidated` | `payments` | 12,000 | 12,000 | 0 | 0 | **0** | 37,459,316.93 | 37,459,316.93 | 0.00 | 0.00 | **0.00** *(180 drift)* |
| `batch_medallion_dq` | `orders` | 12,300 | 11,316 | 684 | 300 | **0** | 37,838,253.37 | 13,981,125.11 | 23,478,191.82 | 378,936.44 | **0.00** |
| `batch_medallion_dq` | `payments` | 12,000 | 11,005 | 995 | 0 | **0** | 37,459,316.93 | 13,581,313.10 | 23,878,003.83 | 0.00 | **0.00** |
| `realtime_microbatch_streaming` | `orders` | 12,300 | 11,316 | 684 | 300 | **0** | 37,838,253.37 | 13,981,125.11 | 23,478,191.82 | 378,936.44 | **0.00** |
| `realtime_microbatch_streaming` | `payments` | 12,000 | 10,987 | 1,013 | 0 | **0** | 37,459,316.93 | 13,557,040.94 | 23,902,275.99 | 0.00 | **0.00** |

![Reconciliation Parity and Quarantine Breakdown](docs/assets/reconciliation_and_quarantine.png)

---

## Engineering Decisions & Design Trade-offs

- **Quarantine Router vs. Silent Drop**: Dropping malformed rows breaks financial auditability. Routing failed rows with `failed_pillar` and `quarantine_reason` into `quarantine_events` preserves 100% `SUM(amount)` parity (`$0.00` variance) while keeping Gold tables clean for BI.
- **Cross-Platform Parquet Persistence**: On Linux/CI with Hadoop native libraries, `persist_dataframe` writes native Spark Parquet partitions; on Windows without `winutils.exe`, it falls back cleanly to PyArrow Parquet so local development and Linux CI share identical code paths.
- **Broadcast Join for Cross-Microbatch Deduplication**: Passing thousands of seen keys into a SQL `IN (...)` predicate bloats Catalyst's AST analyzer. Broadcasting a small seen-key DataFrame keeps micro-batch Catalyst planning fast and bounded.
- **Declarative DAG + Circuit-Breaker Gate**: Rather than letting upstream schema/null spikes corrupt downstream BI marts, the orchestrator evaluates `Completeness >= 90%` as a circuit-breaker gate and logs every task attempt to `obs_pipeline_sla_runs`.

---

## Repository Structure

```text
lakehouse-reliability-observability/
├── app/dashboard.py                  # Streamlit + Plotly Executive Dashboard
├── bi/
│   ├── powerbi/
│   │   ├── DATA_MODEL.md             # Star schema cardinality & 3-page report spec
│   │   ├── measures.dax              # DAX measures for Reliability, Freshness, Revenue
│   │   └── powerquery_load.pq        # Power Query M loader for Gold Parquet exports
│   └── tableau/
│       └── calculated_fields.md      # Tableau LOD & KPI formulas + layout spec
├── configs/pipeline.yaml             # Generator, Spark, SLA, and path settings
├── docs/assets/                      # Generated PNG charts
├── results/                          # Benchmark JSON & CSV observability outputs
├── scripts/run_benchmark.py          # End-to-end PySpark benchmark + chart generator
├── src/lakehouse/
│   ├── api.py                        # FastAPI Observability & Orchestration API
│   ├── benchmark.py                  # 3-mode runner & Gold/Observability exporter
│   ├── config.py                     # Pydantic config models & YAML loader
│   ├── dq.py                         # 6-pillar DQ matrix & PII leak scanner
│   ├── generator.py                  # Multi-domain stream generator with fault injection
│   ├── medallion.py                  # Bronze -> Silver -> Gold + Quarantine Router
│   ├── orchestrator.py               # Declarative DAG, retries, circuit breaker, ledger
│   ├── reconciliation.py             # Row-count & financial dollar parity engine
│   └── spark_session.py              # SparkSession factory & cross-platform persistence
└── tests/                            # Pytest suite (generator, PySpark DQ/recon, API)
```

---

## Quickstart

```bash
# 1. Create Python 3.12 virtual environment and install dependencies (Java 17 required)
python -m venv .venv
.venv\Scripts\activate  # or source .venv/bin/activate on Linux/macOS
pip install -e ".[dev]"

# 2. Run the 3-mode PySpark benchmark & generate charts + Gold exports
python scripts/run_benchmark.py

# 3. Launch the FastAPI Observability API
uvicorn lakehouse.api:app --reload --port 8000

# 4. Run lint, format check, and test suite
ruff check src tests scripts
ruff format --check src tests scripts
pytest -v
```

---

## Limitations & Scope for Improvement

- **Simulated Micro-Batching vs. Kafka/Delta Live**: The `realtime_microbatch_streaming` mode partitions chronological events in local Spark to benchmark micro-batching deterministically without external Kafka/ZooKeeper dependencies; production deployment would connect `readStream` to Kafka/Event Hubs and write to Delta Lake / Apache Iceberg with ACID `MERGE`.
- **Single-Node `local[*]` Execution**: Throughput (`1,296.77 rec/s` batch, `141.90 rec/s` micro-batch) reflects single-JVM Windows execution overhead rather than a multi-node YARN/Kubernetes cluster.
- **Static Deterministic Seed**: The synthetic stream uses `seed=42` for reproducibility; production observability would add drift detection (PSI/KS tests) across rolling daily partitions.
