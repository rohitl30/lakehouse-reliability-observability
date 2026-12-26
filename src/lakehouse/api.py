"""FastAPI Observability API for Lakehouse Reliability, Reconciliation, and Orchestration."""

from __future__ import annotations

import json
from pathlib import Path

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from lakehouse.config import load_config
from lakehouse.orchestrator import LakehouseOrchestrator

app = FastAPI(
    title="Lakehouse Reliability & Observability API",
    version="0.1.0",
    description="6-Pillar Data Quality, Financial Reconciliation, and Pipeline Orchestration API",
)

RESULTS_DIR = Path("results")


class OrchestrateRequest(BaseModel):
    """Request body for triggering a pipeline orchestration run."""

    mode: str = "batch_medallion_dq"


def _load_summary() -> dict:
    summary_path = RESULTS_DIR / "benchmark_summary.json"
    if not summary_path.exists():
        raise HTTPException(
            status_code=404,
            detail=(
                "No benchmark_summary.json found. "
                "Run scripts/run_benchmark.py or POST /orchestrate."
            ),
        )
    return json.loads(summary_path.read_text(encoding="utf-8"))


@app.get("/health")
def health() -> dict[str, str]:
    """Liveness check."""
    return {"status": "ok", "service": "lakehouse-reliability-observability"}


@app.get("/reliability-matrix")
def get_reliability_matrix(mode: str | None = None) -> dict:
    """Return 6-pillar reliability scores across modes (or filtered by mode)."""
    summary = _load_summary()
    rows = summary.get("reliability_matrix", [])
    if mode is not None:
        rows = [r for r in rows if r["mode"] == mode]
    return {"count": len(rows), "pillars": rows}


@app.get("/reconciliation")
def get_reconciliation(mode: str | None = None) -> dict:
    """Return exact row-count and financial dollar parity ledger."""
    summary = _load_summary()
    rows = summary.get("reconciliation_ledger", [])
    if mode is not None:
        rows = [r for r in rows if r["mode"] == mode]
    return {"count": len(rows), "ledger": rows}


@app.get("/runs")
def get_runs() -> dict:
    """Return pipeline SLA run ledger."""
    summary = _load_summary()
    runs = summary.get("pipeline_sla_runs", [])
    return {"count": len(runs), "runs": runs}


@app.post("/orchestrate")
def trigger_orchestrate(req: OrchestrateRequest) -> dict:
    """Execute a live PySpark Medallion DAG run and return telemetry."""
    if req.mode not in {
        "batch_unvalidated",
        "batch_medallion_dq",
        "realtime_microbatch_streaming",
    }:
        raise HTTPException(status_code=400, detail=f"Invalid mode: {req.mode}")

    cfg = load_config()
    orchestrator = LakehouseOrchestrator(cfg)
    run_rec, output = orchestrator.execute_run(mode=req.mode)
    return {
        "run": run_rec.to_dict(),
        "throughput_rec_per_sec": output.throughput_rec_per_sec,
        "quarantine_rate_pct": output.quarantine_rate_pct,
        "order_reconciliation_parity_pct": output.order_reconciliation.parity_pct,
        "payment_reconciliation_parity_pct": output.payment_reconciliation.parity_pct,
    }
