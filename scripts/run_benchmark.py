"""Run the PySpark Medallion benchmark suite and generate observability charts."""

from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

from lakehouse.benchmark import run_benchmark_suite
from lakehouse.config import load_config

MODE_LABELS = {
    "batch_unvalidated": "Batch Unvalidated",
    "batch_medallion_dq": "Batch Medallion + DQ",
    "realtime_microbatch_streaming": "Real-Time Micro-Batch",
}

MODE_COLORS = {
    "batch_unvalidated": "#D9534F",
    "batch_medallion_dq": "#2B6CB0",
    "realtime_microbatch_streaming": "#2F855A",
}


def generate_charts(summary: dict, charts_dir: Path) -> None:
    """Render the 3 publication-grade PNG charts from real benchmark results."""
    charts_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update(
        {
            "font.size": 10,
            "axes.titlesize": 12,
            "axes.titleweight": "bold",
            "axes.edgecolor": "#CCCCCC",
            "axes.linewidth": 0.8,
        }
    )

    # 1. 6-Pillar Reliability Matrix Scorecard
    pillars_order = [
        "Completeness",
        "Freshness",
        "Accuracy",
        "Privacy",
        "Integrity",
        "Reconciliation",
    ]
    matrix = summary["reliability_matrix"]
    modes = [
        "batch_unvalidated",
        "batch_medallion_dq",
        "realtime_microbatch_streaming",
    ]

    x = np.arange(len(pillars_order))
    width = 0.25

    fig, ax = plt.subplots(figsize=(11, 5.5), dpi=160)
    for idx, mode in enumerate(modes):
        scores = [
            next(r["score_pct"] for r in matrix if r["mode"] == mode and r["pillar"] == p)
            for p in pillars_order
        ]
        offset = (idx - 1) * width
        bars = ax.bar(
            x + offset,
            scores,
            width,
            label=MODE_LABELS[mode],
            color=MODE_COLORS[mode],
            edgecolor="white",
            linewidth=0.7,
        )
        for bar, val in zip(bars, scores, strict=True):
            ax.text(
                bar.get_x() + bar.get_width() / 2.0,
                bar.get_height() + 1.2,
                f"{val:.1f}%",
                ha="center",
                va="bottom",
                fontsize=7.5,
                fontweight="bold",
            )

    ax.axhline(95.0, color="#4A5568", linestyle="--", linewidth=1.1, label="SLA Target (95%)")
    ax.set_xticks(x)
    ax.set_xticklabels(pillars_order, fontweight="bold")
    ax.set_ylim(0, 114)
    ax.set_ylabel("Reliability Score (%)")
    ax.set_title("6-Pillar Lakehouse Reliability Matrix: Unvalidated vs. Batch DQ vs. Real-Time")
    ax.grid(axis="y", linestyle=":", alpha=0.5)
    ax.legend(loc="lower right", frameon=True, facecolor="white")
    fig.tight_layout()
    fig.savefig(charts_dir / "reliability_matrix_scorecard.png", dpi=160)
    plt.close(fig)

    # 2. Batch vs. Real-Time Trade-off (Throughput, Freshness Lag, Processing Latency)
    mode_rows = {m["mode"]: m for m in summary["modes"]}
    labels = [MODE_LABELS[m] for m in modes]
    colors = [MODE_COLORS[m] for m in modes]

    fig, axes = plt.subplots(1, 3, figsize=(13.5, 4.8), dpi=160)

    # Panel A: Throughput (rec/s)
    throughputs = [mode_rows[m]["throughput_rec_per_sec"] for m in modes]
    b0 = axes[0].bar(labels, throughputs, color=colors, width=0.55)
    axes[0].set_title("Throughput (records / sec)")
    axes[0].set_ylabel("Records / sec")
    axes[0].tick_params(axis="x", rotation=15)
    axes[0].grid(axis="y", linestyle=":", alpha=0.5)
    for bar, val in zip(b0, throughputs, strict=True):
        axes[0].text(
            bar.get_x() + bar.get_width() / 2.0,
            bar.get_height() * 1.02,
            f"{val:,.0f}",
            ha="center",
            va="bottom",
            fontsize=8.5,
            fontweight="bold",
        )
    axes[0].set_ylim(0, max(throughputs) * 1.18)

    # Panel B: Freshness Lag P50 vs P95 (seconds)
    p50_fresh = [mode_rows[m]["freshness_lag_p50_sec"] for m in modes]
    p95_fresh = [mode_rows[m]["freshness_lag_p95_sec"] for m in modes]
    fx = np.arange(len(modes))
    bw = 0.34
    b1 = axes[1].bar(fx - bw / 2, p50_fresh, bw, label="P50 Lag (s)", color="#4299E1")
    b2 = axes[1].bar(fx + bw / 2, p95_fresh, bw, label="P95 Lag (s)", color="#1A365D")
    axes[1].set_xticks(fx)
    axes[1].set_xticklabels(labels, rotation=15)
    axes[1].set_title("Data Freshness Lag (seconds)")
    axes[1].set_ylabel("Seconds (Lower is Fresher)")
    axes[1].grid(axis="y", linestyle=":", alpha=0.5)
    axes[1].legend(fontsize=8)
    for bar, val in zip(b1, p50_fresh, strict=True):
        axes[1].text(
            bar.get_x() + bar.get_width() / 2.0,
            bar.get_height() + max(p95_fresh) * 0.02,
            f"{val:.1f}s",
            ha="center",
            va="bottom",
            fontsize=7.5,
        )
    for bar, val in zip(b2, p95_fresh, strict=True):
        axes[1].text(
            bar.get_x() + bar.get_width() / 2.0,
            bar.get_height() + max(p95_fresh) * 0.02,
            f"{val:.1f}s",
            ha="center",
            va="bottom",
            fontsize=7.5,
        )
    axes[1].set_ylim(0, max(p95_fresh) * 1.18)

    # Panel C: Per-Cycle Processing Latency P50 vs P95 (ms)
    p50_lat = [mode_rows[m]["processing_latency_p50_ms"] for m in modes]
    p95_lat = [mode_rows[m]["processing_latency_p95_ms"] for m in modes]
    b3 = axes[2].bar(fx - bw / 2, p50_lat, bw, label="P50 Latency (ms)", color="#68D391")
    b4 = axes[2].bar(fx + bw / 2, p95_lat, bw, label="P95 Latency (ms)", color="#22543D")
    axes[2].set_xticks(fx)
    axes[2].set_xticklabels(labels, rotation=15)
    axes[2].set_title("Cycle Processing Latency (ms)")
    axes[2].set_ylabel("Milliseconds")
    axes[2].grid(axis="y", linestyle=":", alpha=0.5)
    axes[2].legend(fontsize=8)
    for bar, val in zip(b3, p50_lat, strict=True):
        axes[2].text(
            bar.get_x() + bar.get_width() / 2.0,
            bar.get_height() + max(p95_lat) * 0.02,
            f"{val:.0f}",
            ha="center",
            va="bottom",
            fontsize=7.5,
        )
    for bar, val in zip(b4, p95_lat, strict=True):
        axes[2].text(
            bar.get_x() + bar.get_width() / 2.0,
            bar.get_height() + max(p95_lat) * 0.02,
            f"{val:.0f}",
            ha="center",
            va="bottom",
            fontsize=7.5,
        )
    axes[2].set_ylim(0, max(p95_lat) * 1.18)

    fig.suptitle(
        "Batch vs. Real-Time Micro-Batch Trade-Offs (PySpark local[*])",
        fontsize=13,
        fontweight="bold",
        y=1.02,
    )
    fig.tight_layout()
    fig.savefig(charts_dir / "batch_vs_realtime_tradeoff.png", dpi=160, bbox_inches="tight")
    plt.close(fig)

    # 3. Reconciliation Waterfall & Quarantine Breakdown (Batch Medallion DQ)
    recon = summary["reconciliation_ledger"]
    ord_r = next(r for r in recon if r["mode"] == "batch_medallion_dq" and r["domain"] == "orders")
    q_rows = [r for r in summary["quarantine_breakdown"] if r["mode"] == "batch_medallion_dq"]

    fig, (ax_l, ax_r) = plt.subplots(1, 2, figsize=(13, 5.0), dpi=160)

    # Left: Orders Row Accounting Waterfall (Source -> Gold + Quarantine + Deduped)
    wf_labels = ["Bronze\nSource", "Gold\nClean", "Quarantine\n(DQ Faults)", "Deduped\nRetries"]
    wf_vals = [
        ord_r["source_rows"],
        ord_r["gold_rows"],
        ord_r["quarantine_rows"],
        ord_r["deduped_rows"],
    ]
    wf_colors = ["#4A5568", "#2F855A", "#DD6B20", "#3182CE"]
    bars_wf = ax_l.bar(wf_labels, wf_vals, color=wf_colors, width=0.55)
    ax_l.set_title(
        f"Orders Reconciliation Parity (Variance = {ord_r['row_variance']} rows, "
        f"${ord_r['amount_variance']:.2f})"
    )
    ax_l.set_ylabel("Row Count")
    ax_l.grid(axis="y", linestyle=":", alpha=0.5)
    for bar, val in zip(bars_wf, wf_vals, strict=True):
        ax_l.text(
            bar.get_x() + bar.get_width() / 2.0,
            bar.get_height() + max(wf_vals) * 0.015,
            f"{val:,}",
            ha="center",
            va="bottom",
            fontsize=9,
            fontweight="bold",
        )
    ax_l.set_ylim(0, max(wf_vals) * 1.15)

    # Right: Quarantine Breakdown by Failed Pillar
    pillar_totals: dict[str, int] = {}
    for r in q_rows:
        pillar_totals[r["failed_pillar"]] = (
            pillar_totals.get(r["failed_pillar"], 0) + r["quarantined_rows"]
        )
    sorted_pillars = sorted(pillar_totals.items(), key=lambda kv: kv[1], reverse=True)
    p_names = [kv[0] for kv in sorted_pillars]
    p_counts = [kv[1] for kv in sorted_pillars]
    y_pos = np.arange(len(p_names))
    bars_q = ax_r.barh(y_pos, p_counts, color="#E53E3E", height=0.55)
    ax_r.set_yticks(y_pos)
    ax_r.set_yticklabels(p_names, fontweight="bold")
    ax_r.invert_yaxis()
    ax_r.set_xlabel("Quarantined Events")
    ax_r.set_title("Quarantined Faults by Pillar (Orders + Payments)", fontsize=11)
    ax_r.grid(axis="x", linestyle=":", alpha=0.5)
    for bar, val in zip(bars_q, p_counts, strict=True):
        ax_r.text(
            bar.get_width() + max(p_counts) * 0.02,
            bar.get_y() + bar.get_height() / 2.0,
            f"{val:,}",
            ha="left",
            va="center",
            fontsize=9,
            fontweight="bold",
        )
    ax_r.set_xlim(0, max(p_counts) * 1.18)

    fig.tight_layout()
    fig.savefig(charts_dir / "reconciliation_and_quarantine.png", dpi=160)
    plt.close(fig)


def main() -> None:
    cfg = load_config()
    summary = run_benchmark_suite(cfg)
    generate_charts(summary, Path(cfg.paths.charts_dir))
    print(json.dumps(summary["modes"], indent=2))


if __name__ == "__main__":
    main()
