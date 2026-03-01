"""
SafeKube-Remediate: Chart Generator for IEEE Paper
====================================================
Generates publication-quality charts from evaluation results.

Produces:
- Fig 1: MTTR Comparison (SafeKube vs Manual)
- Fig 2: Per-Fault Classification & Diagnosis Accuracy
- Fig 3: Risk Score Distribution by Fault Type
- Fig 4: Pipeline Accuracy Breakdown
- Fig 5: Learning Curve (Hsuccess over time)
"""

import json
import os
import matplotlib
matplotlib.use("Agg")  # Non-interactive backend
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import numpy as np


# IEEE paper style
plt.rcParams.update({
    "font.family": "serif",
    "font.size": 10,
    "axes.titlesize": 11,
    "axes.labelsize": 10,
    "xtick.labelsize": 9,
    "ytick.labelsize": 9,
    "legend.fontsize": 9,
    "figure.dpi": 300,
    "savefig.dpi": 300,
    "savefig.bbox": "tight",
    "axes.grid": True,
    "grid.alpha": 0.3,
})

COLORS = {
    "primary": "#2563EB",     # Blue
    "secondary": "#059669",   # Green
    "danger": "#DC2626",      # Red
    "warning": "#D97706",     # Amber
    "purple": "#7C3AED",      # Purple
    "gray": "#6B7280",        # Gray
    "light_blue": "#93C5FD",
    "light_green": "#6EE7B7",
}


def load_summary(path: str = "data/evaluation/summary.json") -> dict:
    with open(path) as f:
        return json.load(f)


def load_comparison(path: str = "data/evaluation/comparison.json") -> dict:
    with open(path) as f:
        return json.load(f)


def fig1_mttr_comparison(summary: dict, comparison: dict, output_dir: str):
    """Bar chart: MTTR comparison SafeKube vs Manual."""
    fig, ax = plt.subplots(figsize=(5, 3.5))

    manual_mttr = comparison["manual_baseline"]["mean_mttr_seconds"]
    safekube_mttr = summary["overall"]["mean_mttr_seconds"]

    bars = ax.bar(
        ["Manual\n(Industry Avg.)", "SafeKube-\nRemediate"],
        [manual_mttr, safekube_mttr],
        color=[COLORS["gray"], COLORS["primary"]],
        width=0.5,
        edgecolor="white",
        linewidth=1.5,
    )

    # Add value labels
    for bar, val in zip(bars, [manual_mttr, safekube_mttr]):
        ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 30,
                f"{val:.0f}s\n({val/60:.1f} min)",
                ha="center", va="bottom", fontsize=9, fontweight="bold")

    # Speedup annotation
    speedup = comparison["improvement"]["mttr_speedup_factor"]
    reduction = comparison["improvement"]["mttr_reduction_percent"]
    ax.annotate(
        f"{speedup}x faster\n({reduction:.0f}% reduction)",
        xy=(1, safekube_mttr), xytext=(0.5, manual_mttr * 0.55),
        fontsize=9, fontweight="bold", color=COLORS["secondary"],
        arrowprops=dict(arrowstyle="->", color=COLORS["secondary"], lw=1.5),
        ha="center",
    )

    ax.set_ylabel("Mean Time to Remediate (seconds)")
    ax.set_title("MTTR: SafeKube-Remediate vs Manual")
    ax.set_ylim(0, manual_mttr * 1.25)

    plt.tight_layout()
    path = os.path.join(output_dir, "fig1_mttr_comparison.png")
    plt.savefig(path)
    plt.close()
    print(f"  Saved: {path}")


def fig2_per_fault_accuracy(summary: dict, output_dir: str):
    """Grouped bar chart: Classification & Diagnosis accuracy per fault."""
    fault_types = []
    clf_accs = []
    diag_accs = []
    rb_accs = []

    for fid in sorted(summary["per_fault_type"].keys()):
        pf = summary["per_fault_type"][fid]
        # Shorten names
        name = pf["fault_name"].replace("BackOff", "").replace("Failure", "Fail").replace("Probe", "Prb")
        fault_types.append(name)
        clf_accs.append(pf["classification_accuracy"] * 100)
        diag_accs.append(pf["diagnosis_accuracy"] * 100)
        rb_accs.append(pf["runbook_accuracy"] * 100)

    x = np.arange(len(fault_types))
    width = 0.25

    fig, ax = plt.subplots(figsize=(7, 4))
    bars1 = ax.bar(x - width, clf_accs, width, label="Classification", color=COLORS["primary"])
    bars2 = ax.bar(x, diag_accs, width, label="Diagnosis", color=COLORS["secondary"])
    bars3 = ax.bar(x + width, rb_accs, width, label="Runbook Selection", color=COLORS["purple"])

    ax.set_ylabel("Accuracy (%)")
    ax.set_title("Pipeline Accuracy by Fault Type")
    ax.set_xticks(x)
    ax.set_xticklabels(fault_types, rotation=15, ha="right")
    ax.set_ylim(0, 115)
    ax.legend(loc="upper right")

    # Value labels
    for bars in [bars1, bars2, bars3]:
        for bar in bars:
            h = bar.get_height()
            ax.text(bar.get_x() + bar.get_width() / 2, h + 1, f"{h:.0f}",
                    ha="center", va="bottom", fontsize=7)

    plt.tight_layout()
    path = os.path.join(output_dir, "fig2_per_fault_accuracy.png")
    plt.savefig(path)
    plt.close()
    print(f"  Saved: {path}")


def fig3_risk_distribution(summary: dict, output_dir: str):
    """Horizontal bar chart: Risk scores per fault type with tier zones."""
    fig, ax = plt.subplots(figsize=(6, 3.5))

    fault_names = []
    risk_scores = []
    colors = []

    for fid in sorted(summary["per_fault_type"].keys()):
        pf = summary["per_fault_type"][fid]
        name = pf["fault_name"]
        fault_names.append(name)
        rs = pf["mean_risk"]
        risk_scores.append(rs)
        if rs < 0.40:
            colors.append(COLORS["secondary"])
        elif rs < 0.70:
            colors.append(COLORS["warning"])
        else:
            colors.append(COLORS["danger"])

    y = np.arange(len(fault_names))
    bars = ax.barh(y, risk_scores, color=colors, height=0.5, edgecolor="white")

    # Tier zones
    ax.axvline(x=0.40, color=COLORS["secondary"], linestyle="--", alpha=0.7, linewidth=1)
    ax.axvline(x=0.70, color=COLORS["danger"], linestyle="--", alpha=0.7, linewidth=1)

    ax.text(0.20, len(fault_names) - 0.3, "Tier 1\nAuto", ha="center", fontsize=7, color=COLORS["secondary"], fontweight="bold")
    ax.text(0.55, len(fault_names) - 0.3, "Tier 2\nNotify", ha="center", fontsize=7, color=COLORS["warning"], fontweight="bold")
    ax.text(0.85, len(fault_names) - 0.3, "Tier 3\nHuman", ha="center", fontsize=7, color=COLORS["danger"], fontweight="bold")

    for bar, val in zip(bars, risk_scores):
        ax.text(val + 0.02, bar.get_y() + bar.get_height() / 2,
                f"{val:.3f}", va="center", fontsize=8)

    ax.set_yticks(y)
    ax.set_yticklabels(fault_names)
    ax.set_xlabel("Risk Score")
    ax.set_title("Risk Score Distribution with Execution Tiers")
    ax.set_xlim(0, 1.0)

    plt.tight_layout()
    path = os.path.join(output_dir, "fig3_risk_distribution.png")
    plt.savefig(path)
    plt.close()
    print(f"  Saved: {path}")


def fig4_pipeline_breakdown(summary: dict, output_dir: str):
    """Stacked accuracy: end-to-end pipeline correctness."""
    fig, ax = plt.subplots(figsize=(5, 4))

    stages = ["Classification", "Diagnosis", "Runbook\nSelection", "Autonomous\nResolution"]
    values = [
        summary["overall"]["classification_accuracy"] * 100,
        summary["overall"]["diagnosis_accuracy"] * 100,
        summary["overall"]["runbook_accuracy"] * 100,
        summary["overall"]["resolution_rate"] * 100,
    ]
    colors_list = [COLORS["primary"], COLORS["secondary"], COLORS["purple"], COLORS["warning"]]

    bars = ax.bar(stages, values, color=colors_list, width=0.55, edgecolor="white", linewidth=1.5)

    for bar, val in zip(bars, values):
        ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 1,
                f"{val:.0f}%", ha="center", va="bottom", fontsize=10, fontweight="bold")

    ax.set_ylabel("Accuracy / Success Rate (%)")
    ax.set_title("End-to-End Pipeline Performance")
    ax.set_ylim(0, 115)

    plt.tight_layout()
    path = os.path.join(output_dir, "fig4_pipeline_breakdown.png")
    plt.savefig(path)
    plt.close()
    print(f"  Saved: {path}")


def fig5_confidence_heatmap(summary: dict, output_dir: str):
    """Heatmap: Classifier vs Diagnosis confidence per fault type."""
    fig, ax = plt.subplots(figsize=(5, 3.5))

    fault_names = []
    clf_confs = []
    diag_confs = []

    for fid in sorted(summary["per_fault_type"].keys()):
        pf = summary["per_fault_type"][fid]
        fault_names.append(pf["fault_name"])
        clf_confs.append(pf["mean_classifier_conf"])
        diag_confs.append(pf["mean_diagnosis_conf"])

    x = np.arange(len(fault_names))
    width = 0.35

    bars1 = ax.bar(x - width / 2, clf_confs, width, label="Classifier", color=COLORS["primary"], alpha=0.8)
    bars2 = ax.bar(x + width / 2, diag_confs, width, label="Diagnosis (LLM)", color=COLORS["secondary"], alpha=0.8)

    # Threshold line
    ax.axhline(y=0.65, color=COLORS["danger"], linestyle="--", alpha=0.7, linewidth=1, label="Confidence threshold")

    for bars in [bars1, bars2]:
        for bar in bars:
            h = bar.get_height()
            ax.text(bar.get_x() + bar.get_width() / 2, h + 0.01,
                    f"{h:.2f}", ha="center", va="bottom", fontsize=7)

    ax.set_ylabel("Confidence Score")
    ax.set_title("Model Confidence by Fault Type")
    ax.set_xticks(x)
    ax.set_xticklabels(fault_names, rotation=15, ha="right", fontsize=8)
    ax.set_ylim(0, 1.1)
    ax.legend(loc="upper right", fontsize=8)

    plt.tight_layout()
    path = os.path.join(output_dir, "fig5_confidence_scores.png")
    plt.savefig(path)
    plt.close()
    print(f"  Saved: {path}")


def fig6_system_architecture_summary(output_dir: str):
    """Simple visual: 6-factor risk formula visualization."""
    fig, ax = plt.subplots(figsize=(7, 2.5))
    ax.axis("off")

    formula = (
        r"$R = w_1(1-C_{clf}) + w_2(1-C_{rem}) + w_3 \cdot A_{risk} + "
        r"w_4 \cdot B_{blast} + w_5 \cdot N_{crit} - w_6 \cdot H_{success}$"
    )
    ax.text(0.5, 0.7, "SafeKube Risk Scoring Formula", fontsize=13, fontweight="bold",
            ha="center", va="center", transform=ax.transAxes)
    ax.text(0.5, 0.35, formula, fontsize=11, ha="center", va="center", transform=ax.transAxes)

    factors = [
        ("w₁=0.15", "Classifier\nUncertainty"),
        ("w₂=0.20", "Remediation\nUncertainty"),
        ("w₃=0.25", "Action\nRisk"),
        ("w₄=0.15", "Blast\nRadius"),
        ("w₅=0.15", "Namespace\nCriticality"),
        ("w₆=0.10", "Historical\nSuccess"),
    ]

    for i, (weight, label) in enumerate(factors):
        x_pos = 0.08 + i * 0.155
        color = COLORS["danger"] if i < 5 else COLORS["secondary"]
        sign = "+" if i < 5 else "−"
        ax.text(x_pos, 0.05, f"{sign} {weight}\n{label}", fontsize=7, ha="center", va="center",
                transform=ax.transAxes,
                bbox=dict(boxstyle="round,pad=0.3", facecolor=color, alpha=0.15, edgecolor=color))

    plt.tight_layout()
    path = os.path.join(output_dir, "fig6_risk_formula.png")
    plt.savefig(path)
    plt.close()
    print(f"  Saved: {path}")


def generate_all_charts():
    """Generate all charts from evaluation data."""
    output_dir = "data/evaluation/figures"
    os.makedirs(output_dir, exist_ok=True)

    print("\nGenerating IEEE paper figures...")

    summary = load_summary()
    comparison = load_comparison()

    fig1_mttr_comparison(summary, comparison, output_dir)
    fig2_per_fault_accuracy(summary, output_dir)
    fig3_risk_distribution(summary, output_dir)
    fig4_pipeline_breakdown(summary, output_dir)
    fig5_confidence_heatmap(summary, output_dir)
    fig6_system_architecture_summary(output_dir)

    print(f"\nAll figures saved to {output_dir}/")


if __name__ == "__main__":
    generate_all_charts()