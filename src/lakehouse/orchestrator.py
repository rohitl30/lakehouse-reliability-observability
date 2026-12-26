"""Declarative DAG Orchestrator with Retries, SLA Checks, Circuit-Breaker Gate, and Run Ledger."""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime

from lakehouse.config import PipelineConfig
from lakehouse.generator import GeneratedDataset, generate_lakehouse_streams
from lakehouse.medallion import PipelineRunOutput, run_medallion_pipeline
from lakehouse.spark_session import get_spark_session


@dataclass
class DAGTaskNode:
    """Declarative DAG task definition."""

    name: str
    depends_on: list[str]
    max_retries: int = 1


@dataclass
class TaskExecutionRecord:
    """Execution telemetry for a single DAG task."""

    task_name: str
    status: str
    attempts: int
    duration_ms: float
    message: str


@dataclass
class OrchestrationRunRecord:
    """Run-ledger entry for a full pipeline orchestration."""

    run_id: str
    mode: str
    started_at: str
    finished_at: str
    status: str
    circuit_breaker_tripped: bool
    sla_passed: bool
    overall_reliability_score: float
    duration_seconds: float
    tasks: list[TaskExecutionRecord] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


DEFAULT_DAG: list[DAGTaskNode] = [
    DAGTaskNode(name="generate_or_ingest_bronze", depends_on=[], max_retries=1),
    DAGTaskNode(
        name="run_medallion_transforms",
        depends_on=["generate_or_ingest_bronze"],
        max_retries=2,
    ),
    DAGTaskNode(
        name="circuit_breaker_dq_gate",
        depends_on=["run_medallion_transforms"],
        max_retries=0,
    ),
    DAGTaskNode(
        name="sla_and_reconciliation_audit",
        depends_on=["circuit_breaker_dq_gate"],
        max_retries=0,
    ),
]


class LakehouseOrchestrator:
    """Executes declarative DAGs with retries, circuit-breaker DQ gates, and run-ledger history."""

    def __init__(self, config: PipelineConfig | None = None) -> None:
        self.config = config or PipelineConfig()
        self.run_ledger: list[OrchestrationRunRecord] = []

    def _run_with_retries(
        self,
        node: DAGTaskNode,
        fn: Callable[[], str],
    ) -> TaskExecutionRecord:
        attempts = 0
        t0 = time.perf_counter()
        last_err = ""
        while attempts <= node.max_retries:
            attempts += 1
            try:
                msg = fn()
                return TaskExecutionRecord(
                    task_name=node.name,
                    status="SUCCEEDED",
                    attempts=attempts,
                    duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                    message=msg,
                )
            except Exception as exc:  # pragma: no cover - defensive retry path
                last_err = str(exc)
        return TaskExecutionRecord(
            task_name=node.name,
            status="FAILED",
            attempts=attempts,
            duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
            message=last_err,
        )

    def execute_run(
        self,
        *,
        mode: str = "batch_medallion_dq",
        dataset: GeneratedDataset | None = None,
    ) -> tuple[OrchestrationRunRecord, PipelineRunOutput]:
        """Run the declarative DAG for a given pipeline mode and record telemetry."""
        run_id = f"RUN-{uuid.uuid4().hex[:8].upper()}"
        started_at = datetime.now(UTC).isoformat()
        t0 = time.perf_counter()
        task_records: list[TaskExecutionRecord] = []

        state: dict[str, object] = {}

        def _task_ingest() -> str:
            ds = dataset or generate_lakehouse_streams(self.config.generator)
            state["dataset"] = ds
            return f"Ingested {ds.total_records} raw events across 4 domains"

        def _task_medallion() -> str:
            spark = get_spark_session(self.config.spark)
            ds: GeneratedDataset = state["dataset"]  # type: ignore[assignment]
            out = run_medallion_pipeline(
                spark,
                ds,
                mode=mode,
                batch_id=run_id,
                microbatch_count=self.config.sla.microbatch_count,
                batch_sla_sec=self.config.sla.batch_freshness_threshold_seconds,
                realtime_sla_sec=self.config.sla.realtime_freshness_threshold_seconds,
                min_pillar_score=self.config.sla.min_pillar_score,
            )
            state["output"] = out
            return (
                f"Completed {mode}: gold_orders={out.fact_orders.count()}, "
                f"quarantine={out.quarantine_events.count()}"
            )

        def _task_circuit_breaker() -> str:
            out: PipelineRunOutput = state["output"]  # type: ignore[assignment]
            comp = next(p for p in out.pillars if p.pillar == "Completeness")
            threshold = self.config.sla.circuit_breaker_min_completeness
            tripped = comp.score_pct < threshold
            state["circuit_breaker_tripped"] = tripped
            if tripped:
                return f"TRIPPED: Completeness {comp.score_pct}% < {threshold}%"
            return f"PASSED: Completeness {comp.score_pct}% >= {threshold}%"

        def _task_sla_audit() -> str:
            out: PipelineRunOutput = state["output"]  # type: ignore[assignment]
            avg_score = round(sum(p.score_pct for p in out.pillars) / len(out.pillars), 2)
            all_passed = all(p.sla_passed for p in out.pillars)
            state["overall_score"] = avg_score
            state["sla_passed"] = all_passed
            return f"Overall Reliability={avg_score}%, all_pillars_sla_passed={all_passed}"

        task_fns = {
            "generate_or_ingest_bronze": _task_ingest,
            "run_medallion_transforms": _task_medallion,
            "circuit_breaker_dq_gate": _task_circuit_breaker,
            "sla_and_reconciliation_audit": _task_sla_audit,
        }

        for node in DEFAULT_DAG:
            rec = self._run_with_retries(node, task_fns[node.name])
            task_records.append(rec)
            if rec.status == "FAILED":
                raise RuntimeError(f"DAG task '{node.name}' failed: {rec.message}")

        finished_at = datetime.now(UTC).isoformat()
        total_duration = round(time.perf_counter() - t0, 3)
        tripped = bool(state.get("circuit_breaker_tripped", False))
        sla_passed = bool(state.get("sla_passed", False))
        overall_score = float(state.get("overall_score", 0.0))

        run_record = OrchestrationRunRecord(
            run_id=run_id,
            mode=mode,
            started_at=started_at,
            finished_at=finished_at,
            status="DEGRADED_CIRCUIT_BREAKER" if tripped else "SUCCEEDED",
            circuit_breaker_tripped=tripped,
            sla_passed=sla_passed,
            overall_reliability_score=overall_score,
            duration_seconds=total_duration,
            tasks=task_records,
        )
        self.run_ledger.append(run_record)
        return run_record, state["output"]  # type: ignore[return-value]
