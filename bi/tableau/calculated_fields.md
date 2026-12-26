# Tableau Calculated Fields & Dashboard Layout

## 1. Calculated Fields (LOD & KPI Formulas)

### Overall Reliability Score (%)
```tableau
{ FIXED [Mode] : AVG([Score Pct]) }
```

### Freshness SLA Compliance (%)
```tableau
AVG(IF [Pillar] = "Freshness" THEN [Score Pct] END)
```

### Net Revenue (USD)
```tableau
SUM(IF [Order Status] IN ("COMPLETED", "PENDING") THEN [Order Amount] ELSE 0 END)
```

### Quarantine Rate (%)
```tableau
COUNTD([Record Id]) / MAX({ FIXED : SUM(IF [Mode] = "batch_medallion_dq" THEN [Source Rows] END) }) * 100
```

### Financial Parity Variance ($)
```tableau
SUM([Source Amount]) - (SUM([Gold Amount]) + SUM([Quarantine Amount]) + SUM([Deduped Amount]))
```

## 2. Dashboard Layout Specification
- **Top KPI Banner**: Overall Reliability %, Freshness SLA %, Reconciliation Variance ($), Quarantine Rate %.
- **Left Pane**: 6-Pillar Heatmap (`Mode` vs `Pillar`, colored Red < 95%, Green >= 95%).
- **Right Pane**: Batch vs. Real-Time Freshness Lag & Throughput trade-off scatter/bar chart.
- **Bottom Pane**: Quarantine Triage Table (`Domain`, `Failed Pillar`, `Quarantine Reason`, `Quarantined Amount`).
