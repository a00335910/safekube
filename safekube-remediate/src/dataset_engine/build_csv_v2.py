"""
Build training_data_v2.csv from raw bundle JSON files.

Sources:
  - data/dataset/bundles/          → healthy labels
  - data/dataset/bundles_new_linux/ → 45 fault types

Feature groups extracted:
  1. Current-window metrics (CPU, memory, network, restarts)
  2. Pre-fault baseline metrics + delta features
  3. Log signals (per-type counts + dominant)
  4. K8s events (per-reason counts + dominant)
  5. K8s instant state (OOM termination, pod phase, waiting reason)
  6. Node pressure flags
  7. HPA / resource quota state
  8. Cascade / dependency impact
"""

import json
import glob
import os
import numpy as np
import pandas as pd
from collections import defaultdict

HEALTHY_DIR = "data/dataset/bundles"
FAULT_DIR   = "data/dataset/bundles_new_linux"
OUTPUT_CSV  = "data/dataset/training/training_data_v2.csv"

# ── Categorical vocabularies (discovered in prior scan) ───────────────────────
SIGNAL_TYPES   = ["connection_refused", "grpc_error", "http_5xx",
                  "permission_denied", "resource_exhausted", "timeout"]

EVENT_REASONS  = ["BackOff", "Created", "Failed", "Killing", "Pulled", "Pulling",
                  "SandboxChanged", "ScalingReplicaSet", "Scheduled", "Started",
                  "SuccessfulCreate", "SuccessfulDelete", "Unhealthy", "Updated"]

FAULT_HINTS    = ["crashloop_backoff", "pod_failure", "pod_kill", "readiness_probe_fail"]

TERMINATED_REASONS = ["OOMKilled", "Error", "Completed", "ContainerCannotRun",
                       "DeadlineExceeded"]

# ── Helpers ───────────────────────────────────────────────────────────────────

def _agg_pod_metrics(pod_metrics_dict: dict) -> dict:
    """Aggregate Prometheus pod metrics across all pods in the window."""
    if not pod_metrics_dict:
        return {}

    slots = defaultdict(list)
    for metrics in pod_metrics_dict.values():
        for mkey, stats in metrics.items():
            if not isinstance(stats, dict):
                continue
            for skey in ("min", "max", "mean", "last", "trend"):
                v = stats.get(skey)
                if v is not None:
                    slots[f"{mkey}__{skey}"].append(float(v))

    agg = {}
    MAX_KEYS = {"cpu_usage_millicores__max", "restart_count__last",
                "restart_rate_10m__last"}
    for k, vals in slots.items():
        agg[k] = max(vals) if k in MAX_KEYS else float(np.mean(vals))
    return agg


def _flat_metrics(agg: dict, prefix: str = "") -> dict:
    """Rename aggregated metric keys to flat feature names."""
    mapping = {
        "cpu_usage_millicores__max":          f"{prefix}cpu_max",
        "cpu_usage_millicores__mean":         f"{prefix}cpu_mean",
        "cpu_usage_millicores__last":         f"{prefix}cpu_last",
        "cpu_usage_millicores__trend":        f"{prefix}cpu_trend",
        "cpu_usage_millicores__min":          f"{prefix}cpu_min",
        "memory_working_set_mib__max":        f"{prefix}mem_ws_max",
        "memory_working_set_mib__last":       f"{prefix}mem_ws_last",
        "memory_working_set_mib__mean":       f"{prefix}mem_ws_mean",
        "memory_working_set_mib__trend":      f"{prefix}mem_ws_trend",
        "memory_rss_mib__last":               f"{prefix}mem_rss_last",
        "memory_rss_mib__trend":              f"{prefix}mem_rss_trend",
        "restart_count__last":                f"{prefix}restart_count",
        "restart_rate_10m__last":             f"{prefix}restart_rate_10m",
        "network_rx_bytes__mean":             f"{prefix}net_rx_mean",
        "network_rx_bytes__trend":            f"{prefix}net_rx_trend",
        "network_tx_bytes__mean":             f"{prefix}net_tx_mean",
        "network_tx_bytes__trend":            f"{prefix}net_tx_trend",
        "network_rx_errors__mean":            f"{prefix}net_rx_errors",
        "network_tx_errors__mean":            f"{prefix}net_tx_errors",
    }
    return {feat: agg.get(raw, 0.0) for raw, feat in mapping.items()}


def _node_pressure(instant_state: dict) -> dict:
    """Return binary flags for any node pressure conditions."""
    def _any_active(entries):
        return int(any(
            float(e.get("value", [0, "0"])[1]) == 1
            for e in (entries or [])
        ))
    return {
        "node_memory_pressure": _any_active(instant_state.get("node_memory_pressure", [])),
        "node_cpu_pressure":    _any_active(instant_state.get("node_cpu_pressure", [])),
        "node_disk_pressure":   _any_active(instant_state.get("node_disk_pressure", [])),
    }


def _pod_phase_flags(instant_state: dict) -> dict:
    """Binary flags for each pod phase from kube_pod_status_phase metrics."""
    active = set()
    for entry in instant_state.get("pod_phase", []):
        if float(entry.get("value", [0, "0"])[1]) == 1:
            active.add(entry["metric"].get("phase", ""))
    return {
        "phase_running":   int("Running"   in active),
        "phase_pending":   int("Pending"   in active),
        "phase_failed":    int("Failed"    in active),
        "phase_succeeded": int("Succeeded" in active),
        "phase_unknown":   int("Unknown"   in active),
    }


def _terminated_reason_flags(oom_events: list) -> dict:
    """
    kube_pod_container_status_last_terminated_reason entries.
    Returns count per reason (value == 1 means currently showing that reason).
    """
    counts = defaultdict(int)
    for entry in (oom_events or []):
        if float(entry.get("value", [0, "0"])[1]) == 1:
            reason = entry["metric"].get("reason", "unknown")
            counts[reason] += 1
    return {f"terminated_{r.lower()}": counts.get(r, 0) for r in TERMINATED_REASONS}


def _hpa_features(instant_state: dict) -> dict:
    """HPA current vs max replicas."""
    current_vals = [
        float(e.get("value", [0, "0"])[1])
        for e in instant_state.get("hpa_current_replicas", [])
    ]
    max_vals = [
        float(e.get("value", [0, "0"])[1])
        for e in instant_state.get("hpa_max_replicas", [])
    ]
    has_hpa  = int(bool(current_vals))
    at_max   = 0
    if current_vals and max_vals:
        at_max = int(max(current_vals) >= max(max_vals))
    return {"has_hpa": has_hpa, "hpa_at_max": at_max}


def _quota_features(instant_state: dict) -> dict:
    """Resource quota utilisation ratio (used / hard)."""
    used = {
        e["metric"].get("resource"): float(e.get("value", [0, "0"])[1])
        for e in instant_state.get("resource_quota_used", [])
    }
    hard = {
        e["metric"].get("resource"): float(e.get("value", [0, "0"])[1])
        for e in instant_state.get("resource_quota_hard", [])
    }
    if not used or not hard:
        return {"quota_cpu_pct": 0.0, "quota_mem_pct": 0.0, "has_quota": 0}

    cpu_ratio = used.get("cpu", 0) / (hard.get("cpu", 1) or 1)
    mem_ratio = used.get("memory", 0) / (hard.get("memory", 1) or 1)
    return {"quota_cpu_pct": cpu_ratio, "quota_mem_pct": mem_ratio, "has_quota": 1}


def _log_features(logs: dict) -> dict:
    """Per-signal-type counts + totals + dominant signal."""
    agg_signals = logs.get("aggregate_signals") or {}
    total_classified = sum(agg_signals.values())
    pod_logs = logs.get("pod_logs") or {}

    error_count   = sum(v.get("error_line_count", 0)   for v in pod_logs.values())
    warning_count = sum(v.get("warning_line_count", 0) for v in pod_logs.values())
    total_lines   = sum(v.get("total_lines", 0)        for v in pod_logs.values())

    feats = {
        "log_total_lines":   total_lines,
        "log_error_count":   error_count,
        "log_warning_count": warning_count,
        "log_signal_count":  total_classified,
        "dominant_log_signal": logs.get("dominant_signal") or "none",
    }
    for sig in SIGNAL_TYPES:
        feats[f"sig_{sig}"] = agg_signals.get(sig, 0)
    return feats


def _event_features(events: dict) -> dict:
    """Per-reason event counts + totals + dominant reason."""
    reason_counts = events.get("reason_counts") or {}
    hints         = events.get("fault_hints") or []
    feats = {
        "event_total":        events.get("total_event_count", 0),
        "event_warning":      events.get("warning_event_count", 0),
        "dominant_event_reason": events.get("dominant_reason") or "none",
    }
    for r in EVENT_REASONS:
        feats[f"evt_{r.lower()}"] = reason_counts.get(r, 0)
    for h in FAULT_HINTS:
        feats[f"hint_{h}"] = int(h in hints)
    return feats


def _cascade_features(dep_impact: dict, target_svc: str) -> dict:
    """Degraded/down service counts, pod waiting reason, cascade depth."""
    all_health  = dep_impact.get("all_service_health") or {}
    degraded    = sum(1 for v in all_health.values() if v.get("degraded"))
    down        = sum(1 for v in all_health.values() if v.get("completely_down"))
    direct_deps = len(dep_impact.get("direct_dependencies") or [])
    upstream    = len(dep_impact.get("upstream_dependents") or [])
    cascade     = dep_impact.get("cascade_depth", 0)

    # Waiting reason of the target service's pod
    waiting_reason = "none"
    for pod in (dep_impact.get("pod_states") or {}).get(target_svc, []):
        for container in pod.get("containers", []):
            wr = container.get("waiting_reason")
            if wr:
                waiting_reason = wr
                break

    return {
        "degraded_service_count": degraded,
        "down_service_count":     down,
        "direct_dep_count":       direct_deps,
        "upstream_dep_count":     upstream,
        "cascade_depth":          cascade,
        "waiting_reason":         waiting_reason,
    }


def _delta_features(current: dict, baseline: dict) -> dict:
    """Compute absolute and ratio deltas between fault window and baseline."""
    keys = [
        ("cpu_mean", "delta_cpu_mean"),
        ("cpu_max",  "delta_cpu_max"),
        ("cpu_trend","delta_cpu_trend"),
        ("mem_ws_last",  "delta_mem_ws_last"),
        ("mem_ws_trend", "delta_mem_ws_trend"),
        ("mem_rss_last", "delta_mem_rss_last"),
        ("net_rx_mean",  "delta_net_rx_mean"),
        ("net_rx_trend", "delta_net_rx_trend"),
        ("net_tx_mean",  "delta_net_tx_mean"),
        ("net_tx_trend", "delta_net_tx_trend"),
    ]
    feats = {}
    for cur_key, feat_key in keys:
        cur_val  = current.get(cur_key, 0.0)
        base_val = baseline.get(cur_key, 0.0)
        feats[feat_key] = cur_val - base_val

    # Ratios — informative for spike detection
    base_cpu = baseline.get("cpu_mean", 0.0) or 0.0
    feats["cpu_ratio"] = (current.get("cpu_mean", 0.0) / base_cpu) if base_cpu > 0.5 else 0.0

    base_rx = baseline.get("net_rx_mean", 0.0) or 0.0
    feats["net_rx_ratio"] = (current.get("net_rx_mean", 0.0) / base_rx) if base_rx > 1.0 else 0.0

    return feats


# ── Main extraction ───────────────────────────────────────────────────────────

def extract_bundle(path: str) -> dict | None:
    try:
        with open(path) as f:
            b = json.load(f)
    except Exception as e:
        print(f"  SKIP {path}: {e}")
        return None

    label_info    = b.get("label", {})
    fault_type    = label_info.get("fault_type", "unknown")
    target_svc    = label_info.get("target_service", "unknown")

    metrics_win   = b.get("metrics_window", {})
    instant_state = metrics_win.get("instant_state", {})
    logs          = b.get("logs", {})
    events        = b.get("events", {})
    dep_impact    = b.get("dependency_impact", {})

    # ── Current window metrics ────────────────────────────────────────────────
    cur_agg  = _agg_pod_metrics(metrics_win.get("pod_metrics", {}))
    cur_flat = _flat_metrics(cur_agg)

    # ── Pre-fault baseline metrics (fault bundles only) ───────────────────────
    baseline_data = instant_state.get("pre_fault_baseline", {})
    base_pod_metrics = (baseline_data.get("metrics") or {}).get("pod_metrics", {})
    base_agg  = _agg_pod_metrics(base_pod_metrics)
    base_flat = _flat_metrics(base_agg, prefix="base_")

    has_baseline = int(bool(base_pod_metrics))
    delta = _delta_features(cur_flat, {k[5:]: v for k, v in base_flat.items()}) \
            if has_baseline else {k: 0.0 for k in [
                "delta_cpu_mean","delta_cpu_max","delta_cpu_trend",
                "delta_mem_ws_last","delta_mem_ws_trend","delta_mem_rss_last",
                "delta_net_rx_mean","delta_net_rx_trend",
                "delta_net_tx_mean","delta_net_tx_trend",
                "cpu_ratio","net_rx_ratio"]}

    # ── All feature groups ────────────────────────────────────────────────────
    row = {"run_id": b.get("run_id", ""), "fault_type": fault_type,
           "target_service": target_svc, "has_baseline": has_baseline}
    row.update(cur_flat)
    row.update(base_flat)
    row.update(delta)
    row.update(_log_features(logs))
    row.update(_event_features(events))
    row.update(_pod_phase_flags(instant_state))
    row.update(_terminated_reason_flags(instant_state.get("oom_events", [])))
    row.update(_node_pressure(instant_state))
    row.update(_hpa_features(instant_state))
    row.update(_quota_features(instant_state))
    row.update(_cascade_features(dep_impact, target_svc))
    return row


# ── Run ───────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    rows = []

    healthy_paths = glob.glob(f"{HEALTHY_DIR}/*.json")
    fault_paths   = glob.glob(f"{FAULT_DIR}/*.json")
    all_paths     = healthy_paths + fault_paths

    print(f"Processing {len(healthy_paths)} healthy + {len(fault_paths)} fault bundles...")

    for path in all_paths:
        row = extract_bundle(path)
        if row:
            rows.append(row)

    df = pd.DataFrame(rows).fillna(0)

    # ── Stratified 80/20 train/test split ────────────────────────────────────
    from sklearn.model_selection import train_test_split
    train_idx, test_idx = train_test_split(
        df.index, test_size=0.2, random_state=42, stratify=df["fault_type"]
    )
    df["split"] = "train"
    df.loc[test_idx, "split"] = "test"

    os.makedirs(os.path.dirname(OUTPUT_CSV), exist_ok=True)
    df.to_csv(OUTPUT_CSV, index=False)

    # ── Summary ───────────────────────────────────────────────────────────────
    print(f"\nDone. Rows: {len(df)} | Columns: {len(df.columns)}")
    print(f"Fault types: {df['fault_type'].nunique()}")
    print(f"Train: {(df['split']=='train').sum()} | Test: {(df['split']=='test').sum()}")
    print(f"\nFeature groups:")
    feat_cols = [c for c in df.columns if c not in
                 ("run_id","fault_type","target_service","split","has_baseline")]
    numeric  = [c for c in feat_cols if df[c].dtype != object]
    categoric= [c for c in feat_cols if df[c].dtype == object]
    print(f"  Numeric:     {len(numeric)}")
    print(f"  Categorical: {len(categoric)} → {categoric}")
    print(f"\nSaved to: {OUTPUT_CSV}")
