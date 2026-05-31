"""
build_enhanced_dataset.py
Generates training_data_enhanced.csv from bundles_new_linux + existing training_data.csv.

New features added over training_data.csv:
  text field:
    + fault_hints       – Chaos-inferred fault type hints from K8s events (36.9% populated)
    + event_msg         – First warning event message text (Chaos Mesh details)
    + net_rx / net_tx   – Network throughput mean + trend (key for network fault subtyping)
    + cpu_max / trend   – CPU statistical distribution beyond just the last value
    + mem_rss           – RSS memory (more accurate OOM signal than working set)
    + log_warnings      – Warning-line count from pod logs
    + log_snippet       – First classified log line text (grpc method / http endpoint)
    + cascade           – cascade_depth and degraded service names

  new structured columns (for downstream feature ablation / ML pipelines):
    fault_hints_list, net_rx_mean, net_tx_mean, net_rx_trend, net_tx_trend,
    cpu_max_millicores, cpu_trend, cpu_mean_millicores,
    mem_rss_last_mib, mem_rss_trend, mem_working_set_trend,
    log_warning_count, log_snippet,
    degraded_services, event_first_msg,
    direct_dep_count, upstream_dep_count
"""

import csv
import glob
import json
import os
import re
import sys
from collections import defaultdict

RAW_DIR    = "m:/safekube/kubes/safekube-remediate/data/dataset/bundles_new_linux"
SRC_CSV    = "m:/safekube/kubes/safekube-remediate/data/dataset/training/training_data.csv"
OUT_CSV    = "m:/safekube/kubes/safekube-remediate/data/dataset/training/training_data_enhanced.csv"

# ──────────────────────────────────────────────────────────────────────────────
# Helper utilities
# ──────────────────────────────────────────────────────────────────────────────

def pod_short(pod_name: str) -> str:
    """Return last 5 chars of a pod name (matches existing convention)."""
    return pod_name[-5:] if len(pod_name) >= 5 else pod_name


def fmt_trend(val) -> str:
    """Format a trend float as +N or -N (integer)."""
    if val is None:
        return "+0"
    return f"+{int(round(val))}" if val >= 0 else str(int(round(val)))


def active_phases(phase_list: list) -> list:
    """Return pod phases whose value==1 (active)."""
    active = []
    for entry in phase_list:
        try:
            if str(entry.get("value", [None, "0"])[1]) == "1":
                active.append(entry["metric"]["phase"])
        except Exception:
            pass
    return active


def pressure_conditions(node_list: list) -> list:
    """Return node condition names that are true (value==1)."""
    conditions = []
    seen = set()
    for entry in node_list:
        try:
            if str(entry.get("value", [None, "0"])[1]) == "1":
                cond = entry["metric"].get("condition", "")
                if cond and cond not in seen:
                    conditions.append(cond)
                    seen.add(cond)
        except Exception:
            pass
    return conditions


def clean_snippet(line: str, max_len: int = 130) -> str:
    """Strip outer quotes/braces and truncate a log line for embedding."""
    line = line.strip().strip('"').strip("'")
    # Remove JSON formatting noise at start
    line = re.sub(r'^\{?"?', '', line)
    return line[:max_len]


# ──────────────────────────────────────────────────────────────────────────────
# Feature extraction from a single bundle dict
# ──────────────────────────────────────────────────────────────────────────────

def extract_features(d: dict) -> dict:
    label       = d.get("label", {})
    mw          = d.get("metrics_window", {})
    pod_metrics = mw.get("pod_metrics", {})
    instant     = mw.get("instant_state", {})
    logs        = d.get("logs", {})
    events_sec  = d.get("events", {})
    dep_impact  = d.get("dependency_impact", {})

    # ── Pick the primary (target) pod ──────────────────────────────────────
    # Usually only one pod in metrics, but take the first one
    primary_pod = next(iter(pod_metrics), None)
    pm = pod_metrics.get(primary_pod, {}) if primary_pod else {}
    pod_id = pod_short(primary_pod) if primary_pod else "?"

    # ── CPU ────────────────────────────────────────────────────────────────
    cpu         = pm.get("cpu_usage_millicores", {})
    cpu_last    = cpu.get("last", 0) or 0
    cpu_max     = cpu.get("max", 0) or 0
    cpu_mean    = cpu.get("mean", 0) or 0
    cpu_trend   = cpu.get("trend", 0) or 0

    # ── Memory ─────────────────────────────────────────────────────────────
    mem_ws      = pm.get("memory_working_set_mib", {})
    mem_last    = mem_ws.get("last", 0) or 0
    mem_trend   = mem_ws.get("trend", 0) or 0
    mem_rss     = pm.get("memory_rss_mib", {})
    mem_rss_last  = mem_rss.get("last", 0) or 0
    mem_rss_trend = mem_rss.get("trend", 0) or 0

    # ── Restarts ───────────────────────────────────────────────────────────
    restarts        = pm.get("restart_count", {})
    restart_last    = int(restarts.get("last", 0) or 0)
    restart_rate    = pm.get("restart_rate_10m", {})
    restart_rate_v  = restart_rate.get("last", 0) or 0

    # ── Network ────────────────────────────────────────────────────────────
    net_rx      = pm.get("network_rx_bytes", {})
    net_rx_mean = net_rx.get("mean", 0) or 0
    net_rx_trend= net_rx.get("trend", 0) or 0
    net_tx      = pm.get("network_tx_bytes", {})
    net_tx_mean = net_tx.get("mean", 0) or 0
    net_tx_trend= net_tx.get("trend", 0) or 0

    # ── OOM events ─────────────────────────────────────────────────────────
    oom_count   = len(instant.get("oom_events", []))

    # ── Node pressure ──────────────────────────────────────────────────────
    all_pressure = []
    all_pressure += pressure_conditions(instant.get("node_memory_pressure", []))
    all_pressure += pressure_conditions(instant.get("node_cpu_pressure", []))
    all_pressure += pressure_conditions(instant.get("node_disk_pressure", []))
    # de-dup while preserving order
    seen = set(); pressure_str = []
    for p in all_pressure:
        if p not in seen:
            pressure_str.append(p); seen.add(p)

    # ── Pod phases ─────────────────────────────────────────────────────────
    phases = active_phases(instant.get("pod_phase", []))

    # ── Resource quota ─────────────────────────────────────────────────────
    rq_used = instant.get("resource_quota_used", [])
    rq_hard = instant.get("resource_quota_hard", [])
    rq_pct  = None
    if rq_used and rq_hard:
        try:
            used_v = float(rq_used[0]["value"][1])
            hard_v = float(rq_hard[0]["value"][1])
            if hard_v > 0:
                rq_pct = round(used_v / hard_v * 100, 1)
        except Exception:
            pass

    # ── Logs ───────────────────────────────────────────────────────────────
    agg_signals     = logs.get("aggregate_signals", {}) or {}
    dominant_signal = logs.get("dominant_signal")
    log_signals_str = ", ".join(sorted(agg_signals.keys())) if agg_signals else "none"

    # Collect classified lines across all pods
    classified_lines_all = []
    error_count_total   = 0
    warning_count_total = 0
    for pod_log in logs.get("pod_logs", {}).values():
        classified_lines_all.extend(pod_log.get("classified_lines", []))
        error_count_total   += pod_log.get("error_line_count", 0) or 0
        warning_count_total += pod_log.get("warning_line_count", 0) or 0

    # Build log_errors snippets (existing behaviour: up to 3 classified lines)
    log_error_snippets = []
    for cl in classified_lines_all[:3]:
        snippet = clean_snippet(cl.get("line", ""), max_len=110)
        if snippet:
            log_error_snippets.append(f'"{snippet}"')

    # NEW: first classified line as a single feature
    first_log_snippet = ""
    if classified_lines_all:
        first_log_snippet = clean_snippet(classified_lines_all[0].get("line", ""), max_len=130)

    # ── Events ─────────────────────────────────────────────────────────────
    reason_counts   = events_sec.get("reason_counts", {}) or {}
    dominant_reason = events_sec.get("dominant_reason")
    fault_hints     = events_sec.get("fault_hints", []) or []
    warning_ev_cnt  = events_sec.get("warning_event_count", 0) or 0

    events_list = events_sec.get("events", []) or []
    # First warning event message
    first_warning_msg = ""
    for ev in events_list:
        if ev.get("type") == "Warning" and ev.get("message"):
            first_warning_msg = ev["message"][:130].strip()
            break

    # ── Dependency impact ──────────────────────────────────────────────────
    cascade_depth     = dep_impact.get("cascade_depth", 0) or 0
    direct_deps       = dep_impact.get("direct_dependencies", []) or []
    upstream_deps     = dep_impact.get("upstream_dependents", []) or []
    all_svc_health    = dep_impact.get("all_service_health", {}) or {}
    degraded_svcs     = [
        svc for svc, h in all_svc_health.items()
        if svc != label.get("target_service") and (h.get("degraded") or h.get("completely_down"))
    ]

    # ── Build enhanced text field ──────────────────────────────────────────
    parts = []

    # Events block
    ev_str = ", ".join(sorted(reason_counts.keys())) if reason_counts else "none"
    parts.append(f"events: {ev_str}")
    parts.append(f"dominant_event: {dominant_reason or 'none'}")

    # NEW: fault hints
    if fault_hints:
        parts.append(f"fault_hints: {', '.join(sorted(set(fault_hints)))}")

    # NEW: first warning event message
    if first_warning_msg:
        parts.append(f"event_msg: {first_warning_msg}")

    # Log signals block (existing)
    parts.append(f"log_signals: {log_signals_str}")
    parts.append(f"dominant_log: {dominant_signal or 'none'}")

    # NEW: log error/warning counts
    parts.append(f"log_errors: {error_count_total} warnings: {warning_count_total}")

    # Classified log snippets (existing behaviour kept)
    if log_error_snippets:
        for s in log_error_snippets:
            parts.append(s)

    # NEW: first log snippet as distinct token (if not already covered)
    if first_log_snippet and not log_error_snippets:
        parts.append(f"log_snippet: {first_log_snippet}")

    # Memory (working set + NEW: rss)
    parts.append(
        f"mem: {pod_id}:{int(round(mem_last))}MiB "
        f"rss:{int(round(mem_rss_last))}MiB "
        f"trend:{fmt_trend(mem_trend)}"
    )

    # CPU (existing last/limit + NEW: max + trend)
    cpu_limit = int(round(cpu_last))          # placeholder — limit not in raw data
    parts.append(
        f"cpu: {pod_id}:{int(round(cpu_last))}/{cpu_limit}m "
        f"max:{int(round(cpu_max))}m "
        f"mean:{int(round(cpu_mean))}m "
        f"trend:{fmt_trend(cpu_trend)}"
    )

    # NEW: network throughput
    parts.append(
        f"net_rx: {int(round(net_rx_mean))}B/s trend:{fmt_trend(net_rx_trend)}"
    )
    parts.append(
        f"net_tx: {int(round(net_tx_mean))}B/s trend:{fmt_trend(net_tx_trend)}"
    )

    # Restarts
    parts.append(
        f"restarts: {pod_id}:{restart_last}(+{int(round(restart_rate_v))}/10m)"
    )

    # OOM events
    parts.append(f"oom_events: {oom_count}")

    # Resource quota (when available)
    if rq_pct is not None:
        parts.append(f"resource_quota_pct: {rq_pct}%")

    # Node pressure
    parts.append(f"node_pressure: {', '.join(pressure_str) if pressure_str else 'none'}")

    # Pod phases
    parts.append(f"pod_phase: {', '.join(phases) if phases else 'none'}")

    # NEW: cascade / degraded services
    cascade_parts = [f"depth={cascade_depth}"]
    if degraded_svcs:
        cascade_parts.append(f"degraded={','.join(degraded_svcs)}")
    parts.append(f"cascade: {' '.join(cascade_parts)}")

    text = " | ".join(parts)

    # ── Return structured feature dict ──────────────────────────────────────
    return {
        # --- label metadata (from raw JSON) ---
        "run_id":            d.get("run_id", ""),
        "fault_type":        label.get("fault_type", ""),
        "fault_category":    label.get("fault_category", ""),
        "severity":          label.get("severity", ""),
        "target_service":    label.get("target_service", ""),
        "chaos_kind":        label.get("chaos_kind", ""),
        "injection_time":    label.get("injection_time", ""),
        "duration_seconds":  label.get("duration_seconds", ""),
        # --- enriched text ---
        "text":              text,
        # --- label ---
        "label":             label.get("fault_type", ""),
        "confidence":        label.get("confidence", 1.0),
        # --- NEW structured feature columns ---
        "fault_hints":           ", ".join(sorted(set(fault_hints))) if fault_hints else "",
        "event_first_msg":       first_warning_msg,
        "net_rx_mean_bps":       round(net_rx_mean, 2),
        "net_tx_mean_bps":       round(net_tx_mean, 2),
        "net_rx_trend_bps":      round(net_rx_trend, 2),
        "net_tx_trend_bps":      round(net_tx_trend, 2),
        "cpu_last_millicores":   round(cpu_last, 2),
        "cpu_max_millicores":    round(cpu_max, 2),
        "cpu_mean_millicores":   round(cpu_mean, 2),
        "cpu_trend_millicores":  round(cpu_trend, 2),
        "mem_ws_last_mib":       round(mem_last, 2),
        "mem_ws_trend_mib":      round(mem_trend, 2),
        "mem_rss_last_mib":      round(mem_rss_last, 2),
        "mem_rss_trend_mib":     round(mem_rss_trend, 2),
        "restart_count":         restart_last,
        "restart_rate_10m":      round(restart_rate_v, 4),
        "oom_event_count":       oom_count,
        "log_error_count":       error_count_total,
        "log_warning_count":     warning_count_total,
        "log_signal_count":      len(agg_signals),
        "first_log_snippet":     first_log_snippet,
        "warning_event_count":   warning_ev_cnt,
        "dominant_log_signal":   dominant_signal or "",
        "dominant_event_reason": dominant_reason or "",
        "cascade_depth":         cascade_depth,
        "degraded_services":     ", ".join(degraded_svcs) if degraded_svcs else "",
        "direct_dep_count":      len(direct_deps),
        "upstream_dep_count":    len(upstream_deps),
        "resource_quota_pct":    rq_pct if rq_pct is not None else "",
        "node_pressure_flags":   ", ".join(pressure_str) if pressure_str else "",
        "active_pod_phases":     ", ".join(phases) if phases else "",
    }


# ──────────────────────────────────────────────────────────────────────────────
# Main
# ──────────────────────────────────────────────────────────────────────────────

def main():
    # Load existing CSV → split + source mapping keyed by run_id
    split_map  = {}
    source_map = {}
    with open(SRC_CSV, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            rid = row["run_id"]
            split_map[rid]  = row.get("split", "train")
            source_map[rid] = row.get("source", "chaos_mesh")

    bundle_files = sorted(glob.glob(os.path.join(RAW_DIR, "*.json")))
    print(f"Found {len(bundle_files)} bundle files")

    OUTPUT_COLUMNS = [
        # identity / label
        "run_id", "fault_type", "fault_category", "severity",
        "target_service", "chaos_kind", "injection_time", "duration_seconds",
        # enriched text (DeBERTa input)
        "text",
        # label
        "label", "confidence",
        # split / provenance
        "split", "source",
        # ── NEW structured feature columns ──────────────────────────────────
        "fault_hints",
        "event_first_msg",
        "net_rx_mean_bps", "net_tx_mean_bps",
        "net_rx_trend_bps", "net_tx_trend_bps",
        "cpu_last_millicores", "cpu_max_millicores",
        "cpu_mean_millicores", "cpu_trend_millicores",
        "mem_ws_last_mib", "mem_ws_trend_mib",
        "mem_rss_last_mib", "mem_rss_trend_mib",
        "restart_count", "restart_rate_10m",
        "oom_event_count",
        "log_error_count", "log_warning_count", "log_signal_count",
        "first_log_snippet",
        "warning_event_count",
        "dominant_log_signal", "dominant_event_reason",
        "cascade_depth", "degraded_services",
        "direct_dep_count", "upstream_dep_count",
        "resource_quota_pct",
        "node_pressure_flags", "active_pod_phases",
    ]

    written = 0
    skipped = 0

    with open(OUT_CSV, "w", newline="", encoding="utf-8") as out_f:
        writer = csv.DictWriter(out_f, fieldnames=OUTPUT_COLUMNS)
        writer.writeheader()

        for fpath in bundle_files:
            try:
                with open(fpath, encoding="utf-8") as f:
                    d = json.load(f)

                row = extract_features(d)
                rid = row["run_id"]
                row["split"]  = split_map.get(rid, "train")
                row["source"] = source_map.get(rid, "chaos_mesh")

                writer.writerow(row)
                written += 1

            except Exception as e:
                print(f"  SKIP {os.path.basename(fpath)}: {e}", file=sys.stderr)
                skipped += 1

    print(f"\nDone: {written} rows written, {skipped} skipped")
    print(f"Output → {OUT_CSV}")


if __name__ == "__main__":
    main()
