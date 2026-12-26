// Power Query (M) script to load Gold Star Schema & Observability Marts from Parquet exports
let
    BasePath = "D:\portfolio_projects\lakehouse-reliability-observability\exports\gold\",

    LoadParquet = (fileName as text) =>
        let
            Source = Parquet.Document(File.Contents(BasePath & fileName))
        in
            Source,

    fact_orders = LoadParquet("fact_orders.parquet"),
    fact_payments = LoadParquet("fact_payments.parquet"),
    dim_customers = LoadParquet("dim_customers.parquet"),
    dim_merchants = LoadParquet("dim_merchants.parquet"),
    quarantine_events = LoadParquet("quarantine_events.parquet"),
    obs_reliability_matrix = LoadParquet("obs_reliability_matrix.parquet"),
    obs_reconciliation_ledger = LoadParquet("obs_reconciliation_ledger.parquet"),
    obs_pipeline_sla_runs = LoadParquet("obs_pipeline_sla_runs.parquet")
in
    [
        fact_orders = fact_orders,
        fact_payments = fact_payments,
        dim_customers = dim_customers,
        dim_merchants = dim_merchants,
        quarantine_events = quarantine_events,
        obs_reliability_matrix = obs_reliability_matrix,
        obs_reconciliation_ledger = obs_reconciliation_ledger,
        obs_pipeline_sla_runs = obs_pipeline_sla_runs
    ]
