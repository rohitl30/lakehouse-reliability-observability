"""Tests for Declarative DAG Orchestrator and FastAPI Observability API."""

from __future__ import annotations

import json
from pathlib import Path

from fastapi.testclient import TestClient

from lakehouse.api import app
from lakehouse.config import GeneratorConfig, PipelineConfig
from lakehouse.orchestrator import LakehouseOrchestrator


def test_orchestrator_runs_and_records_ledger() -> None:
    cfg = PipelineConfig(
        generator=GeneratorConfig(
            seed=7,
            num_customers=150,
            num_merchants=25,
            num_orders=600,
            num_payments=600,
        )
    )
    orch = LakehouseOrchestrator(cfg)
    run_rec, output = orch.execute_run(mode="batch_medallion_dq")

    assert run_rec.status == "SUCCEEDED"
    assert not run_rec.circuit_breaker_tripped
    assert len(run_rec.tasks) == 4
    assert all(t.status == "SUCCEEDED" for t in run_rec.tasks)
    assert len(orch.run_ledger) == 1
    assert output.order_reconciliation.is_reconciled


def test_orchestrator_circuit_breaker_trips_on_high_null_rate() -> None:
    cfg = PipelineConfig(
        generator=GeneratorConfig(
            seed=7,
            num_customers=100,
            num_merchants=20,
            num_orders=300,
            num_payments=300,
        )
    )
    cfg.generator.fault_rates.null_required_id = 0.25
    cfg.sla.circuit_breaker_min_completeness = 95.0

    orch = LakehouseOrchestrator(cfg)
    run_rec, _ = orch.execute_run(mode="batch_unvalidated")

    assert run_rec.circuit_breaker_tripped
    assert run_rec.status == "DEGRADED_CIRCUIT_BREAKER"


def test_fastapi_observability_endpoints(tmp_path: Path, monkeypatch) -> None:
    summary = {
        "reliability_matrix": [
            {"mode": "batch_medallion_dq", "pillar": "Completeness", "score_pct": 100.0}
        ],
        "reconciliation_ledger": [
            {"mode": "batch_medallion_dq", "domain": "orders", "row_variance": 0}
        ],
        "pipeline_sla_runs": [{"run_id": "RUN-1234", "mode": "batch_medallion_dq"}],
    }
    (tmp_path / "benchmark_summary.json").write_text(json.dumps(summary), encoding="utf-8")
    monkeypatch.setattr("lakehouse.api.RESULTS_DIR", tmp_path)

    client = TestClient(app)

    r_health = client.get("/health")
    assert r_health.status_code == 200
    assert r_health.json()["status"] == "ok"

    r_mat = client.get("/reliability-matrix", params={"mode": "batch_medallion_dq"})
    assert r_mat.status_code == 200
    assert r_mat.json()["count"] == 1

    r_rec = client.get("/reconciliation")
    assert r_rec.status_code == 200
    assert r_rec.json()["ledger"][0]["row_variance"] == 0

    r_runs = client.get("/runs")
    assert r_runs.status_code == 200
    assert r_runs.json()["count"] == 1

    r_bad = client.post("/orchestrate", json={"mode": "unknown_mode"})
    assert r_bad.status_code == 400
