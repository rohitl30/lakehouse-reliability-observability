"""Configuration models and YAML loader for the lakehouse pipeline."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field


class FaultRatesConfig(BaseModel):
    """Controlled fault-injection rates for synthetic stream generation."""

    null_required_id: float = 0.012
    missing_timestamp: float = 0.008
    out_of_range_amount: float = 0.015
    invalid_currency_or_status: float = 0.010
    duplicate_retry: float = 0.025
    late_arriving_event: float = 0.030
    orphan_foreign_key: float = 0.012
    payment_settlement_mismatch: float = 0.015


class GeneratorConfig(BaseModel):
    """Configuration for multi-domain e-commerce/fintech event generation."""

    seed: int = 42
    num_customers: int = 2000
    num_merchants: int = 250
    num_orders: int = 12000
    num_payments: int = 12000
    fault_rates: FaultRatesConfig = Field(default_factory=FaultRatesConfig)


class SparkConfig(BaseModel):
    """Spark session settings."""

    app_name: str = "lakehouse-reliability-observability"
    master: str = "local[*]"
    shuffle_partitions: int = 4
    driver_memory: str = "2g"


class SLAConfig(BaseModel):
    """SLA thresholds for freshness, data quality, and circuit breakers."""

    batch_freshness_threshold_seconds: float = 300.0
    realtime_freshness_threshold_seconds: float = 10.0
    min_pillar_score: float = 95.0
    circuit_breaker_min_completeness: float = 90.0
    microbatch_count: int = 6


class PathsConfig(BaseModel):
    """Output directory paths."""

    exports_dir: str = "exports/gold"
    results_dir: str = "results"
    charts_dir: str = "docs/assets"


class PipelineConfig(BaseModel):
    """Top-level pipeline configuration."""

    generator: GeneratorConfig = Field(default_factory=GeneratorConfig)
    spark: SparkConfig = Field(default_factory=SparkConfig)
    sla: SLAConfig = Field(default_factory=SLAConfig)
    paths: PathsConfig = Field(default_factory=PathsConfig)


def load_config(path: str | Path | None = None) -> PipelineConfig:
    """Load pipeline configuration from YAML, falling back to defaults."""
    if path is None:
        default_path = Path("configs/pipeline.yaml")
        if default_path.exists():
            path = default_path
        else:
            return PipelineConfig()

    raw: dict[str, Any] = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    return PipelineConfig.model_validate(raw)
