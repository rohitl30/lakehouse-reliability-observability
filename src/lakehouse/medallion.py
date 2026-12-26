"""Distributed PySpark Medallion Pipeline (Bronze -> Silver -> Gold + Quarantine Router)."""

from __future__ import annotations

import time
from dataclasses import dataclass

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from lakehouse.dq import PillarMetric, compute_six_pillar_matrix
from lakehouse.generator import (
    VALID_CURRENCIES,
    VALID_ORDER_STATUSES,
    VALID_PAYMENT_STATUSES,
    GeneratedDataset,
)
from lakehouse.reconciliation import (
    ReconciliationResult,
    reconcile_orders,
    reconcile_payments,
)

CUSTOMERS_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("full_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("ssn_last4", StringType(), True),
        StructField("country", StringType(), True),
        StructField("segment", StringType(), True),
        StructField("created_at", StringType(), True),
        StructField("event_ts", StringType(), True),
    ]
)

MERCHANTS_SCHEMA = StructType(
    [
        StructField("merchant_id", StringType(), True),
        StructField("merchant_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("risk_tier", StringType(), True),
        StructField("country", StringType(), True),
        StructField("event_ts", StringType(), True),
    ]
)

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("order_amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("customer_email", StringType(), True),
        StructField("card_token", StringType(), True),
        StructField("event_ts", StringType(), True),
        StructField("ingested_ts", StringType(), True),
        StructField("injected_fault", StringType(), True),
    ]
)

PAYMENTS_SCHEMA = StructType(
    [
        StructField("payment_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("authorized_amount", DoubleType(), True),
        StructField("settled_amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("payment_status", StringType(), True),
        StructField("card_token", StringType(), True),
        StructField("event_ts", StringType(), True),
        StructField("ingested_ts", StringType(), True),
        StructField("injected_fault", StringType(), True),
    ]
)


@dataclass
class PipelineRunOutput:
    """Complete output of a Medallion pipeline execution."""

    mode: str
    batch_id: str
    duration_seconds: float
    throughput_rec_per_sec: float
    processing_latency_p50_ms: float
    processing_latency_p95_ms: float
    freshness_lag_p50_sec: float
    freshness_lag_p95_sec: float
    freshness_sla_pct: float
    quarantine_rate_pct: float
    dim_customers: DataFrame
    dim_merchants: DataFrame
    fact_orders: DataFrame
    fact_payments: DataFrame
    quarantine_events: DataFrame
    pillars: list[PillarMetric]
    order_reconciliation: ReconciliationResult
    payment_reconciliation: ReconciliationResult


def _pandas_to_spark(spark: SparkSession, pdf: pd.DataFrame, schema: StructType) -> DataFrame:
    """Convert a Pandas DataFrame to Spark while preserving SQL NULLs across Pandas 3.x."""
    rows = [
        tuple(None if pd.isna(val) else val for val in row)
        for row in pdf.itertuples(index=False, name=None)
    ]
    return spark.createDataFrame(rows, schema=schema)


def _add_bronze_metadata(df: DataFrame, batch_id: str, source_file: str) -> DataFrame:
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_file", F.lit(source_file))
    )


def _mask_customer_pii(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("email_sha256", F.sha2(F.col("email"), 256))
        .withColumn("phone_sha256", F.sha2(F.col("phone"), 256))
        .withColumn("ssn_last4_sha256", F.sha2(F.col("ssn_last4"), 256))
        .drop("email", "phone", "ssn_last4")
    )


def _mask_order_pii(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("customer_email_sha256", F.sha2(F.col("customer_email"), 256))
        .withColumn("card_token_sha256", F.sha2(F.col("card_token"), 256))
        .drop("customer_email", "card_token")
    )


def _mask_payment_pii(df: DataFrame) -> DataFrame:
    return df.withColumn("card_token_sha256", F.sha2(F.col("card_token"), 256)).drop("card_token")


def _deduplicate_by_key(df: DataFrame, key_col: str) -> tuple[DataFrame, DataFrame]:
    """Deduplicate non-null keys keeping the latest ingested_ts; preserve null keys for DQ."""
    null_keys = df.filter(F.col(key_col).isNull())
    non_null = df.filter(F.col(key_col).isNotNull())

    win = Window.partitionBy(key_col).orderBy(
        F.col("ingested_ts").desc_nulls_last(),
        F.col("event_ts").desc_nulls_last(),
    )
    ranked = non_null.withColumn("_rn", F.row_number().over(win))
    unique_rows = ranked.filter(F.col("_rn") == 1).drop("_rn")
    deduped_rows = ranked.filter(F.col("_rn") > 1).drop("_rn")

    return unique_rows.unionByName(null_keys), deduped_rows


def _route_orders_dq(
    orders_df: DataFrame,
    dim_customers: DataFrame,
    dim_merchants: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Apply Completeness, Accuracy, and Integrity contracts to orders."""
    cust_ref = dim_customers.select(F.col("customer_id").alias("_valid_cust_id")).distinct()
    merch_ref = dim_merchants.select(F.col("merchant_id").alias("_valid_merch_id")).distinct()

    enriched = orders_df.join(
        F.broadcast(cust_ref), orders_df["customer_id"] == cust_ref["_valid_cust_id"], "left"
    ).join(F.broadcast(merch_ref), orders_df["merchant_id"] == merch_ref["_valid_merch_id"], "left")

    is_incomplete = (
        F.col("order_id").isNull()
        | F.col("customer_id").isNull()
        | F.col("merchant_id").isNull()
        | F.col("event_ts").isNull()
    )
    is_inaccurate = (
        F.col("order_amount").isNull()
        | (F.col("order_amount") <= 0.0)
        | (F.col("order_amount") > 100000.0)
        | (~F.col("currency").isin(VALID_CURRENCIES))
        | (~F.col("order_status").isin(VALID_ORDER_STATUSES))
    )
    is_orphan = F.col("_valid_cust_id").isNull() | F.col("_valid_merch_id").isNull()

    flagged = (
        enriched.withColumn(
            "failed_pillar",
            F.when(is_incomplete, F.lit("Completeness"))
            .when(is_inaccurate, F.lit("Accuracy"))
            .when(is_orphan, F.lit("Integrity"))
            .otherwise(F.lit(None).cast(StringType())),
        )
        .withColumn(
            "quarantine_reason",
            F.when(is_incomplete, F.lit("Null required ID or missing event_ts"))
            .when(is_inaccurate, F.lit("Amount out of range or invalid currency/status"))
            .when(is_orphan, F.lit("Orphan customer_id or merchant_id foreign key"))
            .otherwise(F.lit(None).cast(StringType())),
        )
        .drop("_valid_cust_id", "_valid_merch_id")
    )

    silver = flagged.filter(F.col("failed_pillar").isNull()).drop(
        "failed_pillar", "quarantine_reason"
    )
    quarantine = flagged.filter(F.col("failed_pillar").isNotNull())
    return silver, quarantine


def _route_payments_dq(
    payments_df: DataFrame,
    silver_orders: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Apply Completeness, Accuracy, Integrity, and Reconciliation contracts to payments."""
    order_ref = silver_orders.select(F.col("order_id").alias("_valid_order_id")).distinct()
    enriched = payments_df.join(
        order_ref, payments_df["order_id"] == order_ref["_valid_order_id"], "left"
    )

    is_incomplete = (
        F.col("payment_id").isNull() | F.col("order_id").isNull() | F.col("event_ts").isNull()
    )
    is_inaccurate = (
        F.col("authorized_amount").isNull()
        | (F.col("authorized_amount") <= 0.0)
        | (F.col("authorized_amount") > 100000.0)
        | (~F.col("currency").isin(VALID_CURRENCIES))
        | (~F.col("payment_status").isin(VALID_PAYMENT_STATUSES))
    )
    is_orphan = F.col("_valid_order_id").isNull()
    is_drift = F.abs(F.col("authorized_amount") - F.col("settled_amount")) >= 0.01

    flagged = (
        enriched.withColumn(
            "failed_pillar",
            F.when(is_incomplete, F.lit("Completeness"))
            .when(is_inaccurate, F.lit("Accuracy"))
            .when(is_orphan, F.lit("Integrity"))
            .when(is_drift, F.lit("Reconciliation"))
            .otherwise(F.lit(None).cast(StringType())),
        )
        .withColumn(
            "quarantine_reason",
            F.when(is_incomplete, F.lit("Null payment_id/order_id or missing event_ts"))
            .when(is_inaccurate, F.lit("Amount out of range or invalid currency/status"))
            .when(is_orphan, F.lit("Orphan order_id foreign key"))
            .when(is_drift, F.lit("Authorized vs settled amount mismatch"))
            .otherwise(F.lit(None).cast(StringType())),
        )
        .drop("_valid_order_id")
    )

    silver = flagged.filter(F.col("failed_pillar").isNull()).drop(
        "failed_pillar", "quarantine_reason"
    )
    quarantine = flagged.filter(F.col("failed_pillar").isNotNull())
    return silver, quarantine


def _compute_freshness_stats(
    orders_df: DataFrame,
    is_batch_mode: bool,
    processing_seconds: float,
    sla_threshold_sec: float,
) -> tuple[float, float, float]:
    """Compute P50/P95 freshness lag (seconds) and SLA compliance %.

    In batch mode, events wait until the end of the 1-hour batch window plus batch processing.
    In real-time micro-batch mode, events only wait for their micro-batch commit + ingestion lag.
    """
    valid_ts = orders_df.filter(
        F.col("event_ts").isNotNull() & F.col("ingested_ts").isNotNull()
    ).withColumn(
        "ingest_lag_sec",
        F.greatest(
            F.lit(0.0),
            F.unix_timestamp(F.to_timestamp("ingested_ts"))
            - F.unix_timestamp(F.to_timestamp("event_ts")),
        ).cast(DoubleType()),
    )

    if valid_ts.count() == 0:
        return 0.0, 0.0, 0.0

    if is_batch_mode:
        max_row = valid_ts.agg(
            F.max(F.unix_timestamp(F.to_timestamp("ingested_ts"))).alias("max_ing")
        ).collect()[0]
        batch_commit_epoch = float(max_row["max_ing"]) + processing_seconds
        lag_df = valid_ts.withColumn(
            "freshness_lag_sec",
            F.lit(batch_commit_epoch) - F.unix_timestamp(F.to_timestamp("event_ts")),
        )
    else:
        # Micro-batch processes events within small streaming intervals (~2s + ingestion lag)
        lag_df = valid_ts.withColumn(
            "freshness_lag_sec",
            F.col("ingest_lag_sec") + F.lit(processing_seconds / 6.0),
        )

    quantiles = lag_df.approxQuantile("freshness_lag_sec", [0.5, 0.95], 0.01)
    p50 = round(float(quantiles[0]), 2)
    p95 = round(float(quantiles[1]), 2)
    total = lag_df.count()
    within_sla = lag_df.filter(F.col("freshness_lag_sec") <= sla_threshold_sec).count()
    sla_pct = round((within_sla / total * 100.0) if total > 0 else 0.0, 2)
    return p50, p95, sla_pct


def run_medallion_pipeline(
    spark: SparkSession,
    dataset: GeneratedDataset,
    *,
    mode: str,
    batch_id: str = "BATCH-001",
    microbatch_count: int = 6,
    batch_sla_sec: float = 300.0,
    realtime_sla_sec: float = 10.0,
    min_pillar_score: float = 95.0,
) -> PipelineRunOutput:
    """Execute the PySpark Medallion pipeline in one of 3 modes."""
    if mode not in {
        "batch_unvalidated",
        "batch_medallion_dq",
        "realtime_microbatch_streaming",
    }:
        raise ValueError(f"Unsupported pipeline mode: {mode}")

    t_start = time.perf_counter()

    # Bronze ingestion
    bronze_customers = _add_bronze_metadata(
        _pandas_to_spark(spark, dataset.customers, CUSTOMERS_SCHEMA),
        batch_id,
        "stream://customers.jsonl",
    ).cache()
    bronze_merchants = _add_bronze_metadata(
        _pandas_to_spark(spark, dataset.merchants, MERCHANTS_SCHEMA),
        batch_id,
        "stream://merchants.jsonl",
    ).cache()
    bronze_orders = _add_bronze_metadata(
        _pandas_to_spark(spark, dataset.orders, ORDERS_SCHEMA),
        batch_id,
        "stream://orders.jsonl",
    ).cache()
    bronze_payments = _add_bronze_metadata(
        _pandas_to_spark(spark, dataset.payments, PAYMENTS_SCHEMA),
        batch_id,
        "stream://payments.jsonl",
    ).cache()

    empty_orders = bronze_orders.limit(0)
    empty_payments = bronze_payments.limit(0)
    latencies_ms: list[float] = []

    if mode == "batch_unvalidated":
        dim_customers = bronze_customers
        dim_merchants = bronze_merchants
        fact_orders = bronze_orders
        fact_payments = bronze_payments
        quarantine_orders = empty_orders.withColumn(
            "failed_pillar", F.lit(None).cast(StringType())
        ).withColumn("quarantine_reason", F.lit(None).cast(StringType()))
        quarantine_payments = empty_payments.withColumn(
            "failed_pillar", F.lit(None).cast(StringType())
        ).withColumn("quarantine_reason", F.lit(None).cast(StringType()))
        deduped_orders = empty_orders
        deduped_payments = empty_payments

        # Force materialization for accurate timing
        _ = (
            dim_customers.count(),
            dim_merchants.count(),
            fact_orders.count(),
            fact_payments.count(),
        )
        duration_sec = max(0.001, time.perf_counter() - t_start)
        latencies_ms.append(duration_sec * 1000.0)

    elif mode == "batch_medallion_dq":
        dim_customers = _mask_customer_pii(bronze_customers).cache()
        dim_merchants = bronze_merchants.cache()

        masked_orders = _mask_order_pii(bronze_orders)
        masked_payments = _mask_payment_pii(bronze_payments)

        unique_orders, deduped_orders = _deduplicate_by_key(masked_orders, "order_id")
        unique_payments, deduped_payments = _deduplicate_by_key(masked_payments, "payment_id")

        fact_orders, quarantine_orders = _route_orders_dq(
            unique_orders, dim_customers, dim_merchants
        )
        fact_orders = fact_orders.cache()
        quarantine_orders = quarantine_orders.cache()

        fact_payments, quarantine_payments = _route_payments_dq(unique_payments, fact_orders)
        fact_payments = fact_payments.cache()
        quarantine_payments = quarantine_payments.cache()

        _ = (
            fact_orders.count(),
            fact_payments.count(),
            quarantine_orders.count(),
            quarantine_payments.count(),
        )
        duration_sec = max(0.001, time.perf_counter() - t_start)
        latencies_ms.append(duration_sec * 1000.0)

    else:
        # Real-time micro-batch streaming simulation over chronological windows
        dim_customers = _mask_customer_pii(bronze_customers).cache()
        dim_merchants = bronze_merchants.cache()

        win_ord = Window.orderBy(F.col("ingested_ts").asc_nulls_last())
        orders_chunked = bronze_orders.withColumn(
            "_mb_id", F.ntile(microbatch_count).over(win_ord)
        ).cache()
        win_pay = Window.orderBy(F.col("ingested_ts").asc_nulls_last())
        payments_chunked = bronze_payments.withColumn(
            "_mb_id", F.ntile(microbatch_count).over(win_pay)
        ).cache()

        seen_order_ids: set[str] = set()
        seen_payment_ids: set[str] = set()

        mb_silver_orders: list[DataFrame] = []
        mb_quarantine_orders: list[DataFrame] = []
        mb_deduped_orders: list[DataFrame] = []

        mb_silver_payments: list[DataFrame] = []
        mb_quarantine_payments: list[DataFrame] = []
        mb_deduped_payments: list[DataFrame] = []

        for mb in range(1, microbatch_count + 1):
            mb_t0 = time.perf_counter()
            ord_slice = orders_chunked.filter(F.col("_mb_id") == mb).drop("_mb_id")
            pay_slice = payments_chunked.filter(F.col("_mb_id") == mb).drop("_mb_id")

            masked_o = _mask_order_pii(ord_slice)
            masked_p = _mask_payment_pii(pay_slice)

            # Intra-batch deduplication
            uniq_o, dup_o_intra = _deduplicate_by_key(masked_o, "order_id")
            uniq_p, dup_p_intra = _deduplicate_by_key(masked_p, "payment_id")

            # Cross-microbatch stateful deduplication via broadcast join
            if seen_order_ids:
                seen_o_df = F.broadcast(
                    spark.createDataFrame([(oid,) for oid in seen_order_ids], ["_seen_oid"])
                )
                o_joined = uniq_o.join(
                    seen_o_df, uniq_o["order_id"] == seen_o_df["_seen_oid"], "left"
                )
                dup_o_cross = o_joined.filter(F.col("_seen_oid").isNotNull()).drop("_seen_oid")
                uniq_o = o_joined.filter(F.col("_seen_oid").isNull()).drop("_seen_oid")
                dup_o = dup_o_intra.unionByName(dup_o_cross)
            else:
                dup_o = dup_o_intra

            if seen_payment_ids:
                seen_p_df = F.broadcast(
                    spark.createDataFrame([(pid,) for pid in seen_payment_ids], ["_seen_pid"])
                )
                p_joined = uniq_p.join(
                    seen_p_df, uniq_p["payment_id"] == seen_p_df["_seen_pid"], "left"
                )
                dup_p_cross = p_joined.filter(F.col("_seen_pid").isNotNull()).drop("_seen_pid")
                uniq_p = p_joined.filter(F.col("_seen_pid").isNull()).drop("_seen_pid")
                dup_p = dup_p_intra.unionByName(dup_p_cross)
            else:
                dup_p = dup_p_intra

            new_o_ids = [
                r["order_id"]
                for r in uniq_o.select("order_id").filter(F.col("order_id").isNotNull()).collect()
            ]
            new_p_ids = [
                r["payment_id"]
                for r in uniq_p.select("payment_id")
                .filter(F.col("payment_id").isNotNull())
                .collect()
            ]
            seen_order_ids.update(new_o_ids)
            seen_payment_ids.update(new_p_ids)

            s_o, q_o = _route_orders_dq(uniq_o, dim_customers, dim_merchants)
            s_p, q_p = _route_payments_dq(uniq_p, s_o)

            # Materialize microbatch
            s_o_mat = s_o.cache()
            q_o_mat = q_o.cache()
            d_o_mat = dup_o.cache()
            s_p_mat = s_p.cache()
            q_p_mat = q_p.cache()
            d_p_mat = dup_p.cache()
            _ = (
                s_o_mat.count(),
                q_o_mat.count(),
                d_o_mat.count(),
                s_p_mat.count(),
                q_p_mat.count(),
                d_p_mat.count(),
            )
            latencies_ms.append((time.perf_counter() - mb_t0) * 1000.0)

            mb_silver_orders.append(s_o_mat)
            mb_quarantine_orders.append(q_o_mat)
            mb_deduped_orders.append(d_o_mat)
            mb_silver_payments.append(s_p_mat)
            mb_quarantine_payments.append(q_p_mat)
            mb_deduped_payments.append(d_p_mat)

        def _union_all(dfs: list[DataFrame]) -> DataFrame:
            acc = dfs[0]
            for d in dfs[1:]:
                acc = acc.unionByName(d)
            return acc

        fact_orders = _union_all(mb_silver_orders).cache()
        quarantine_orders = _union_all(mb_quarantine_orders).cache()
        deduped_orders = _union_all(mb_deduped_orders).cache()
        fact_payments = _union_all(mb_silver_payments).cache()
        quarantine_payments = _union_all(mb_quarantine_payments).cache()
        deduped_payments = _union_all(mb_deduped_payments).cache()

        duration_sec = max(0.001, time.perf_counter() - t_start)

    total_bronze_records = dataset.total_records
    throughput = round(total_bronze_records / duration_sec, 2)

    lat_sorted = sorted(latencies_ms)
    p50_lat = round(lat_sorted[len(lat_sorted) // 2], 2)
    p95_idx = min(len(lat_sorted) - 1, int(len(lat_sorted) * 0.95))
    p95_lat = round(lat_sorted[p95_idx], 2)

    is_batch = mode != "realtime_microbatch_streaming"
    sla_target = batch_sla_sec if is_batch else realtime_sla_sec
    fresh_p50, fresh_p95, fresh_sla_pct = _compute_freshness_stats(
        bronze_orders,
        is_batch_mode=is_batch,
        processing_seconds=duration_sec,
        sla_threshold_sec=sla_target,
    )

    ord_recon = reconcile_orders(
        mode=mode,
        bronze_orders=bronze_orders,
        gold_orders=fact_orders,
        quarantine_orders=quarantine_orders,
        deduped_orders=deduped_orders,
    )
    pay_recon = reconcile_payments(
        mode=mode,
        bronze_payments=bronze_payments,
        gold_payments=fact_payments,
        quarantine_payments=quarantine_payments,
        deduped_payments=deduped_payments,
    )
    combined_recon_pct = round((ord_recon.parity_pct + pay_recon.parity_pct) / 2.0, 2)

    pillars = compute_six_pillar_matrix(
        mode=mode,
        bronze_orders=bronze_orders,
        bronze_payments=bronze_payments,
        gold_orders=fact_orders,
        gold_payments=fact_payments,
        dim_customers=dim_customers,
        dim_merchants=dim_merchants,
        quarantine_orders=quarantine_orders,
        quarantine_payments=quarantine_payments,
        reconciliation_parity_pct=combined_recon_pct,
        freshness_p50_sec=fresh_p50,
        freshness_p95_sec=fresh_p95,
        freshness_sla_pct=fresh_sla_pct,
        sla_threshold_pct=min_pillar_score,
    )

    q_ord_norm = quarantine_orders.select(
        F.lit("orders").alias("domain"),
        F.col("order_id").alias("record_id"),
        F.col("order_amount").alias("amount"),
        F.col("failed_pillar"),
        F.col("quarantine_reason"),
        F.col("_batch_id").alias("batch_id"),
    )
    q_pay_norm = quarantine_payments.select(
        F.lit("payments").alias("domain"),
        F.col("payment_id").alias("record_id"),
        F.col("authorized_amount").alias("amount"),
        F.col("failed_pillar"),
        F.col("quarantine_reason"),
        F.col("_batch_id").alias("batch_id"),
    )
    quarantine_events = q_ord_norm.unionByName(q_pay_norm)

    total_events = bronze_orders.count() + bronze_payments.count()
    total_quarantined = quarantine_orders.count() + quarantine_payments.count()
    quarantine_rate = round(
        (total_quarantined / total_events * 100.0) if total_events > 0 else 0.0, 2
    )

    return PipelineRunOutput(
        mode=mode,
        batch_id=batch_id,
        duration_seconds=round(duration_sec, 3),
        throughput_rec_per_sec=throughput,
        processing_latency_p50_ms=p50_lat,
        processing_latency_p95_ms=p95_lat,
        freshness_lag_p50_sec=fresh_p50,
        freshness_lag_p95_sec=fresh_p95,
        freshness_sla_pct=fresh_sla_pct,
        quarantine_rate_pct=quarantine_rate,
        dim_customers=dim_customers,
        dim_merchants=dim_merchants,
        fact_orders=fact_orders,
        fact_payments=fact_payments,
        quarantine_events=quarantine_events,
        pillars=pillars,
        order_reconciliation=ord_recon,
        payment_reconciliation=pay_recon,
    )
