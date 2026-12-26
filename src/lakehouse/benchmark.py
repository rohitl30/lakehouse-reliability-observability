"""Batch vs. Real-Time Benchmark Runner & Gold/Observability Exporter."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

from lakehouse.config import PipelineConfig, load_config
from lakehouse.generator import generate_lakehouse_streams
from lakehouse.medallion import PipelineRunOutput
from lakehouse.orchestrator import LakehouseOrchestrator
from lakehouse.spark_session import persist_dataframe

MODES = [
    "batch_unvalidated",
    "batch_medallion_dq",
    "realtime_microbatch_streaming",
]


def run_benchmark_suite(config: PipelineConfig | None = None) -> dict:
    """Execute all 3 pipeline modes on the exact same dataset and export results."""
    cfg = config or load_config()
    dataset = generate_lakehouse_streams(cfg.generator)
    orchestrator = LakehouseOrchestrator(cfg)

    results_dir = Path(cfg.paths.results_dir)
    exports_dir = Path(cfg.paths.exports_dir)
    results_dir.mkdir(parents=True, exist_ok=True)
    exports_dir.mkdir(parents=True, exist_ok=True)

    mode_summaries: list[dict] = []
    pillar_rows: list[dict] = []
    recon_rows: list[dict] = []
    run_rows: list[dict] = []
    quarantine_breakdown_rows: list[dict] = []

    gold_reference_output: PipelineRunOutput | None = None

    for mode in MODES:
        run_rec, output = orchestrator.execute_run(mode=mode, dataset=dataset)
        if mode == "batch_medallion_dq":
            gold_reference_output = output

        overall_score = round(sum(p.score_pct for p in output.pillars) / len(output.pillars), 2)
        mode_summaries.append(
            {
                "mode": mode,
                "run_id": run_rec.run_id,
                "total_bronze_records": dataset.total_records,
                "gold_orders": output.fact_orders.count(),
                "gold_payments": output.fact_payments.count(),
                "quarantined_events": output.quarantine_events.count(),
                "quarantine_rate_pct": output.quarantine_rate_pct,
                "duration_seconds": output.duration_seconds,
                "throughput_rec_per_sec": output.throughput_rec_per_sec,
                "processing_latency_p50_ms": output.processing_latency_p50_ms,
                "processing_latency_p95_ms": output.processing_latency_p95_ms,
                "freshness_lag_p50_sec": output.freshness_lag_p50_sec,
                "freshness_lag_p95_sec": output.freshness_lag_p95_sec,
                "freshness_sla_pct": output.freshness_sla_pct,
                "overall_reliability_score": overall_score,
                "sla_passed": run_rec.sla_passed,
                "circuit_breaker_tripped": run_rec.circuit_breaker_tripped,
            }
        )

        for p in output.pillars:
            pillar_rows.append(
                {
                    "mode": mode,
                    "pillar": p.pillar,
                    "score_pct": p.score_pct,
                    "passed_records": p.passed_records,
                    "total_records": p.total_records,
                    "sla_threshold_pct": p.sla_threshold_pct,
                    "sla_passed": p.sla_passed,
                    "details": p.details,
                }
            )

        for recon in (output.order_reconciliation, output.payment_reconciliation):
            recon_rows.append(asdict(recon))

        run_rows.append(
            {
                "run_id": run_rec.run_id,
                "mode": run_rec.mode,
                "started_at": run_rec.started_at,
                "finished_at": run_rec.finished_at,
                "status": run_rec.status,
                "circuit_breaker_tripped": run_rec.circuit_breaker_tripped,
                "sla_passed": run_rec.sla_passed,
                "overall_reliability_score": run_rec.overall_reliability_score,
                "duration_seconds": run_rec.duration_seconds,
            }
        )

        if output.quarantine_events.count() > 0:
            q_agg = (
                output.quarantine_events.groupBy("domain", "failed_pillar")
                .agg(
                    F.count("*").alias("quarantined_rows"),
                    F.round(F.coalesce(F.sum("amount"), F.lit(0.0)), 2).alias("quarantined_amount"),
                )
                .collect()
            )
            for r in q_agg:
                quarantine_breakdown_rows.append(
                    {
                        "mode": mode,
                        "domain": r["domain"],
                        "failed_pillar": r["failed_pillar"],
                        "quarantined_rows": int(r["quarantined_rows"]),
                        "quarantined_amount": float(r["quarantined_amount"]),
                    }
                )

    # Write results artifacts (committed to repo)
    summary_payload = {
        "dataset_counts": {
            "customers": len(dataset.customers),
            "merchants": len(dataset.merchants),
            "orders": len(dataset.orders),
            "payments": len(dataset.payments),
            "total_records": dataset.total_records,
        },
        "modes": mode_summaries,
        "reliability_matrix": pillar_rows,
        "reconciliation_ledger": recon_rows,
        "quarantine_breakdown": quarantine_breakdown_rows,
        "pipeline_sla_runs": run_rows,
    }
    (results_dir / "benchmark_summary.json").write_text(
        json.dumps(summary_payload, indent=2), encoding="utf-8"
    )
    pd.DataFrame(pillar_rows).to_csv(results_dir / "reliability_matrix.csv", index=False)
    pd.DataFrame(recon_rows).to_csv(results_dir / "reconciliation_ledger.csv", index=False)
    pd.DataFrame(run_rows).to_csv(results_dir / "pipeline_sla_runs.csv", index=False)
    pd.DataFrame(quarantine_breakdown_rows).to_csv(
        results_dir / "quarantine_breakdown.csv", index=False
    )

    # Export Gold Star Schema + Observability Marts to exports/gold/
    if gold_reference_output is not None:
        persist_dataframe(
            gold_reference_output.dim_customers,
            exports_dir / "dim_customers.parquet",
            fmt="parquet",
        )
        persist_dataframe(
            gold_reference_output.dim_merchants,
            exports_dir / "dim_merchants.parquet",
            fmt="parquet",
        )
        persist_dataframe(
            gold_reference_output.fact_orders, exports_dir / "fact_orders.parquet", fmt="parquet"
        )
        persist_dataframe(
            gold_reference_output.fact_payments,
            exports_dir / "fact_payments.parquet",
            fmt="parquet",
        )
        persist_dataframe(
            gold_reference_output.quarantine_events,
            exports_dir / "quarantine_events.parquet",
            fmt="parquet",
        )
        pd.DataFrame(pillar_rows).to_parquet(
            exports_dir / "obs_reliability_matrix.parquet", index=False
        )
        pd.DataFrame(recon_rows).to_parquet(
            exports_dir / "obs_reconciliation_ledger.parquet", index=False
        )
        pd.DataFrame(run_rows).to_parquet(
            exports_dir / "obs_pipeline_sla_runs.parquet", index=False
        )

    return summary_payload
