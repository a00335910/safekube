"""
BundleFormatter — converts a raw incident bundle (JSON) into a compact
~300-token diagnostic string for the LLM agent.

Works in two modes:
  - Offline: feed it a bundle dict loaded from a JSON file
  - Live:    feed it the output of the real-time collectors

Target output: ~250-350 tokens (vs ~3000 tokens for raw JSON).
Cost reduction: ~10x per LLM call.
"""

from __future__ import annotations
from typing import Optional


# ── Helpers ───────────────────────────────────────────────────────────────────

def _pod_metric(pod_metrics: dict, metric: str, stat: str, agg="mean") -> float:
    """Aggregate a metric stat across all pods."""
    vals = []
    for m in pod_metrics.values():
        v = m.get(metric, {}).get(stat)
        if v is not None:
            vals.append(float(v))
    if not vals:
        return 0.0
    return max(vals) if agg == "max" else sum(vals) / len(vals)


def _fmt(val: float, unit: str = "", decimals: int = 1) -> str:
    if val == 0:
        return f"0{unit}"
    return f"{val:.{decimals}f}{unit}"


def _trend_arrow(val: float) -> str:
    if val > 0.5:
        return f"+{val:.1f}"
    if val < -0.5:
        return f"{val:.1f}"
    return "~0"


def _any_pressure(entries: list) -> bool:
    return any(float(e.get("value", [0, "0"])[1]) == 1 for e in (entries or []))


def _terminated_reason(oom_events: list) -> str:
    """Extract last terminated reason from kube_pod_container_status_last_terminated_reason."""
    reasons = []
    for e in (oom_events or []):
        if float(e.get("value", [0, "0"])[1]) == 1:
            r = e.get("metric", {}).get("reason", "")
            if r:
                reasons.append(r)
    return ", ".join(sorted(set(reasons))) if reasons else "none"


def _waiting_reason(pod_states: dict, target_svc: str) -> str:
    for pod in (pod_states or {}).get(target_svc, []):
        for c in pod.get("containers", []):
            wr = c.get("waiting_reason") or c.get("terminated_reason")
            if wr:
                return wr
    return "none"


def _degraded_services(all_health: dict) -> list[str]:
    return [s for s, h in (all_health or {}).items() if h.get("degraded") or h.get("completely_down")]


# ── Main formatter ────────────────────────────────────────────────────────────

def format_bundle(bundle: dict) -> str:
    """
    Convert a raw bundle dict into a compact diagnostic string.

    Args:
        bundle: Raw bundle JSON dict (from bundle_writer or JSON file)

    Returns:
        Compact diagnostic string, ~250-350 tokens
    """
    label         = bundle.get("label", {})
    metrics_win   = bundle.get("metrics_window", {})
    instant       = metrics_win.get("instant_state", {})
    pod_metrics   = metrics_win.get("pod_metrics", {})
    logs          = bundle.get("logs", {})
    events        = bundle.get("events", {})
    dep_impact    = bundle.get("dependency_impact", {})
    target_svc    = label.get("target_service", "unknown")
    namespace     = label.get("target_namespace", "staging")

    lines: list[str] = []

    # ── Header ────────────────────────────────────────────────────────────────
    lines.append(f"SERVICE: {target_svc} | NAMESPACE: {namespace} | "
                 f"WINDOW: {metrics_win.get('window_minutes', '?')}min")

    # ── Current metrics ───────────────────────────────────────────────────────
    cpu_mean  = _pod_metric(pod_metrics, "cpu_usage_millicores",   "mean")
    cpu_max   = _pod_metric(pod_metrics, "cpu_usage_millicores",   "max",  "max")
    cpu_trend = _pod_metric(pod_metrics, "cpu_usage_millicores",   "trend")
    mem_last  = _pod_metric(pod_metrics, "memory_working_set_mib", "last")
    mem_trend = _pod_metric(pod_metrics, "memory_working_set_mib", "trend")
    rss_last  = _pod_metric(pod_metrics, "memory_rss_mib",         "last")
    rss_trend = _pod_metric(pod_metrics, "memory_rss_mib",         "trend")
    rx_mean   = _pod_metric(pod_metrics, "network_rx_bytes",       "mean")
    rx_trend  = _pod_metric(pod_metrics, "network_rx_bytes",       "trend")
    tx_mean   = _pod_metric(pod_metrics, "network_tx_bytes",       "mean")
    tx_trend  = _pod_metric(pod_metrics, "network_tx_bytes",       "trend")
    rx_err    = _pod_metric(pod_metrics, "network_rx_errors",      "mean")
    tx_err    = _pod_metric(pod_metrics, "network_tx_errors",      "mean")
    restarts  = _pod_metric(pod_metrics, "restart_count",          "last", "max")
    rst_rate  = _pod_metric(pod_metrics, "restart_rate_10m",       "last", "max")
    mem_limit = _pod_metric(pod_metrics, "memory_limit_mib",       "last", "max")

    # ── Baseline delta ────────────────────────────────────────────────────────
    baseline_data    = instant.get("pre_fault_baseline", {})
    base_pod_metrics = (baseline_data.get("metrics") or {}).get("pod_metrics", {})
    has_baseline     = bool(base_pod_metrics)

    if has_baseline:
        b_cpu  = _pod_metric(base_pod_metrics, "cpu_usage_millicores",   "mean")
        b_mem  = _pod_metric(base_pod_metrics, "memory_working_set_mib", "last")
        b_rx   = _pod_metric(base_pod_metrics, "network_rx_bytes",       "mean")
        b_rx_t = _pod_metric(base_pod_metrics, "network_rx_bytes",       "trend")
        b_tx_t = _pod_metric(base_pod_metrics, "network_tx_bytes",       "trend")
        cpu_ratio = f"ratio:{cpu_mean / b_cpu:.1f}x" if b_cpu > 0.5 else ""
        cpu_delta = f" [base:{b_cpu:.0f}m {cpu_ratio}]" if b_cpu else ""
        mem_delta = f" [base:{b_mem:.0f}MiB]" if b_mem else ""
        rx_delta  = (f" [base_trend:{_trend_arrow(b_rx_t)}B/s]") if b_rx_t else ""
    else:
        cpu_delta = mem_delta = rx_delta = ""

    lines.append("METRICS:")
    lines.append(f"  CPU:    mean={cpu_mean:.0f}m  max={cpu_max:.0f}m  trend={_trend_arrow(cpu_trend)}m/s{cpu_delta}")
    lines.append(f"  Mem WS: last={mem_last:.0f}MiB  trend={_trend_arrow(mem_trend)}MiB/s{mem_delta}")
    lines.append(f"  Mem RSS:{rss_last:.0f}MiB  trend={_trend_arrow(rss_trend)}MiB/s"
                 + (f"  limit={mem_limit:.0f}MiB" if mem_limit > 0 else ""))
    lines.append(f"  Net RX: {rx_mean:.0f}B/s  trend={_trend_arrow(rx_trend)}B/s{rx_delta}")
    lines.append(f"  Net TX: {tx_mean:.0f}B/s  trend={_trend_arrow(tx_trend)}B/s")
    if rx_err > 0 or tx_err > 0:
        lines.append(f"  Net errors: rx={rx_err:.2f}/s  tx={tx_err:.2f}/s")
    lines.append(f"  Restarts: {int(restarts)} total | {int(rst_rate)} new in 10min")

    # ── Terminated / OOM reason ───────────────────────────────────────────────
    term_reason = _terminated_reason(instant.get("oom_events", []))
    lines.append(f"  Terminated reason: {term_reason}")

    # ── K8s state ─────────────────────────────────────────────────────────────
    active_phases = [
        e["metric"].get("phase", "")
        for e in instant.get("pod_phase", [])
        if float(e.get("value", [0, "0"])[1]) == 1
    ]
    phase_str     = ", ".join(active_phases) if active_phases else "unknown"
    waiting       = _waiting_reason(dep_impact.get("pod_states", {}), target_svc)
    node_mem_p    = _any_pressure(instant.get("node_memory_pressure", []))
    node_cpu_p    = _any_pressure(instant.get("node_cpu_pressure", []))
    node_disk_p   = _any_pressure(instant.get("node_disk_pressure", []))
    pressure_flags = []
    if node_mem_p:  pressure_flags.append("MemPressure")
    if node_cpu_p:  pressure_flags.append("CPUPressure")
    if node_disk_p: pressure_flags.append("DiskPressure")

    lines.append("K8S STATE:")
    lines.append(f"  Phase: {phase_str} | Waiting: {waiting}")
    lines.append(f"  Node pressure: {', '.join(pressure_flags) if pressure_flags else 'none'}")

    # HPA
    hpa_cur = instant.get("hpa_current_replicas", [])
    hpa_max = instant.get("hpa_max_replicas", [])
    if hpa_cur:
        cur = max((float(e.get("value",[0,"0"])[1]) for e in hpa_cur), default=0)
        mx  = max((float(e.get("value",[0,"0"])[1]) for e in hpa_max), default=0)
        lines.append(f"  HPA: {int(cur)}/{int(mx)} replicas" +
                     (" [AT MAX]" if cur >= mx > 0 else ""))

    # ── Events ────────────────────────────────────────────────────────────────
    reason_counts = events.get("reason_counts") or {}
    fault_hints   = events.get("fault_hints") or []
    evt_total     = events.get("total_event_count", 0)
    dom_reason    = events.get("dominant_reason") or "none"

    if evt_total > 0:
        reason_str = "  ".join(f"{r}:{c}" for r, c in sorted(reason_counts.items(), key=lambda x: -x[1])[:6])
        lines.append(f"EVENTS ({evt_total} total | dominant: {dom_reason}):")
        lines.append(f"  {reason_str}")
        if fault_hints:
            lines.append(f"  Fault hints: {', '.join(fault_hints)}")
    else:
        lines.append("EVENTS: none")

    # ── Log signals ───────────────────────────────────────────────────────────
    agg_signals   = logs.get("aggregate_signals") or {}
    dominant_sig  = logs.get("dominant_signal") or "none"
    pod_logs      = logs.get("pod_logs") or {}
    err_count     = sum(p.get("error_line_count", 0) for p in pod_logs.values())
    warn_count    = sum(p.get("warning_line_count", 0) for p in pod_logs.values())
    total_lines   = sum(p.get("total_lines", 0) for p in pod_logs.values())

    if agg_signals:
        sig_str = "  ".join(f"{s}:{c}" for s, c in sorted(agg_signals.items(), key=lambda x: -x[1]) if c > 0)
        lines.append(f"LOG SIGNALS (dominant: {dominant_sig}):")
        lines.append(f"  {sig_str} | errors:{err_count}  warnings:{warn_count}  total_lines:{total_lines}")
    else:
        lines.append(f"LOG SIGNALS: none | errors:{err_count}  warnings:{warn_count}  total_lines:{total_lines}")

    # Top 3 notable log lines
    all_classified = []
    for pd in pod_logs.values():
        all_classified.extend(pd.get("classified_lines", []))
    notable = [l for l in all_classified if l.get("severity") in ("error", "warning", "fatal")][:3]
    if not notable:
        notable = all_classified[:3]
    for entry in notable:
        snippet = entry.get("line", "")[:120].strip()
        sigs    = ", ".join(entry.get("signals", []))
        lines.append(f"  [{entry.get('severity','?')}] {snippet}" + (f" [{sigs}]" if sigs else ""))

    # ── Cascade / dependency impact ───────────────────────────────────────────
    all_health  = dep_impact.get("all_service_health") or {}
    degraded    = _degraded_services(all_health)
    direct_deps = dep_impact.get("direct_dependencies") or []
    upstream    = dep_impact.get("upstream_dependents") or []
    cascade_d   = dep_impact.get("cascade_depth", 0)

    lines.append("CASCADE:")
    lines.append(f"  Direct deps: {', '.join(direct_deps) if direct_deps else 'none'}")
    lines.append(f"  Upstream: {', '.join(upstream) if upstream else 'none'}")
    if degraded:
        lines.append(f"  Degraded/down: {', '.join(degraded)} ({len(degraded)}/{len(all_health)})")
    else:
        lines.append(f"  Degraded services: 0/{len(all_health)}")
    if cascade_d > 0:
        lines.append(f"  Cascade depth: {cascade_d}")

    return "\n".join(lines)


def format_bundle_for_prompt(bundle: dict, deployment_spec: Optional[dict] = None) -> str:
    """
    Full prompt-ready diagnostic string including optional deployment spec.

    Args:
        bundle: Raw bundle dict
        deployment_spec: Optional K8s deployment spec dict with keys:
                         memory_limit, cpu_limit, replicas, image, last_image
    """
    diag = format_bundle(bundle)

    if deployment_spec:
        spec_lines = ["DEPLOYMENT SPEC:"]
        if deployment_spec.get("replicas") is not None:
            spec_lines.append(f"  Replicas: {deployment_spec['replicas']}")
        if deployment_spec.get("memory_limit"):
            spec_lines.append(f"  Memory limit: {deployment_spec['memory_limit']}")
        if deployment_spec.get("cpu_limit"):
            spec_lines.append(f"  CPU limit: {deployment_spec['cpu_limit']}")
        if deployment_spec.get("image"):
            spec_lines.append(f"  Image: {deployment_spec['image']}")
        if deployment_spec.get("last_image"):
            spec_lines.append(f"  Last stable image: {deployment_spec['last_image']}")
        diag = diag + "\n" + "\n".join(spec_lines)

    return diag
