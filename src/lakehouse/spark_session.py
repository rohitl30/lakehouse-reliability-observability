"""SparkSession factory and cross-platform Parquet/CSV persistence helpers."""

from __future__ import annotations

import os
import platform
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from lakehouse.config import SparkConfig


def get_spark_session(config: SparkConfig | None = None) -> SparkSession:
    """Create or reuse a local PySpark SparkSession."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    cfg = config or SparkConfig()
    builder = (
        SparkSession.builder.appName(cfg.app_name)
        .master(cfg.master)
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
        .config("spark.default.parallelism", str(cfg.shuffle_partitions))
        .config("spark.driver.memory", cfg.driver_memory)
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def persist_dataframe(
    df: DataFrame,
    output_path: str | Path,
    fmt: str = "parquet",
    mode: str = "overwrite",
) -> Path:
    """Persist a Spark DataFrame to Parquet or CSV cleanly on both Windows and Linux.

    On Linux (or Windows with HADOOP_HOME / winutils.exe), uses native Spark writes.
    On Windows without winutils.exe, converts via Arrow/Pandas and writes with PyArrow/Pandas
    so local execution never fails on Hadoop NativeIO winutils checks.
    """
    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)

    use_native_spark = platform.system() != "Windows" or bool(os.environ.get("HADOOP_HOME"))
    if use_native_spark:
        if fmt == "parquet":
            df.write.mode(mode).parquet(str(target))
        elif fmt == "csv":
            df.coalesce(1).write.mode(mode).option("header", "true").csv(str(target))
        else:
            raise ValueError(f"Unsupported format: {fmt}")
        return target

    pdf = df.toPandas()
    if fmt == "parquet":
        pdf.to_parquet(target, index=False, engine="pyarrow")
    elif fmt == "csv":
        pdf.to_csv(target, index=False)
    else:
        raise ValueError(f"Unsupported format: {fmt}")
    return target
