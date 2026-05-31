"""
Log parser — classifies raw pod log lines into typed signals.

Used by both:
  - Live bundle builder (kubectl logs via K8s API)
  - Loki collector (log streams from Loki)

Output schema (matches bundle formatter expectations):
  {
    "aggregate_signals": {"connection_refused": 3, "http_5xx": 1, ...},
    "dominant_signal": "connection_refused",
    "pod_logs": {
      "<pod_name>": {
        "error_line_count": int,
        "warning_line_count": int,
        "total_lines": int,
        "classified_lines": [
          {"severity": "error"|"warning"|"info"|"fatal",
           "line": str,
           "signals": [str, ...]},
          ...
        ]
      }
    }
  }
"""

from __future__ import annotations
import re
from collections import defaultdict


# ── Signal patterns ───────────────────────────────────────────────────────────
# Each entry: (signal_name, [regex_patterns])
# Patterns are checked case-insensitively against each log line.

SIGNAL_PATTERNS: list[tuple[str, list[str]]] = [
    ("oom",               [r"out of memory", r"\boom\b", r"oomkilled", r"killed.*memory",
                           r"memory.*exhausted", r"cannot allocate"]),
    ("connection_refused",[r"connection refused", r"econnrefused", r"connect: refused",
                           r"dial tcp.*refused", r"no connection"]),
    ("timeout",           [r"\btimeout\b", r"timed out", r"deadline exceeded",
                           r"context deadline", r"read timeout", r"write timeout"]),
    ("dns_error",         [r"no such host", r"dns.*resolv", r"name.*resolution",
                           r"lookup.*failed", r"dial.*no such host"]),
    ("secret_not_found",  [r"secret.*not found", r"no such key", r"secret.*missing",
                           r"env.*not set", r"missing.*secret", r"secretkeyref"]),
    ("image_pull_error",  [r"imagepullbackoff", r"errimagepull", r"pull.*failed",
                           r"unauthorized.*registry", r"manifest.*unknown"]),
    ("http_5xx",          [r"\b5\d{2}\b.*error", r"http.*5\d{2}", r"internal server error",
                           r"service unavailable", r"bad gateway"]),
    ("panic",             [r"\bpanic\b", r"panic:", r"goroutine.*panic"]),
    ("crash",             [r"\bsegfault\b", r"sigsegv", r"sigabrt", r"core dumped",
                           r"fatal error"]),
    ("permission_denied", [r"permission denied", r"access denied", r"forbidden",
                           r"unauthorized", r"403"]),
    ("disk_full",         [r"no space left", r"disk.*full", r"write.*failed.*space",
                           r"quota exceeded"]),
    ("port_conflict",     [r"address already in use", r"bind.*failed", r"port.*in use"]),
    ("config_error",      [r"invalid.*config", r"config.*error", r"parse.*error",
                           r"yaml.*error", r"json.*unmarshal"]),
    ("readiness_fail",    [r"readiness probe.*fail", r"liveness probe.*fail",
                           r"health.*check.*fail", r"probe.*timeout"]),
]

# Compiled once at import time
_COMPILED: list[tuple[str, list[re.Pattern]]] = [
    (name, [re.compile(p, re.IGNORECASE) for p in patterns])
    for name, patterns in SIGNAL_PATTERNS
]

# Severity keywords
_SEVERITY_FATAL   = re.compile(r"\b(fatal|critical|panic)\b", re.IGNORECASE)
_SEVERITY_ERROR   = re.compile(r"\b(error|err|exception|failed|failure)\b", re.IGNORECASE)
_SEVERITY_WARNING = re.compile(r"\b(warn|warning|deprecated)\b", re.IGNORECASE)


# ── Core classifiers ──────────────────────────────────────────────────────────

def classify_line(line: str) -> dict:
    """Classify a single log line.

    Returns:
        {
          "severity": "fatal"|"error"|"warning"|"info",
          "line": str,
          "signals": [str, ...]
        }
    """
    signals = []
    for name, patterns in _COMPILED:
        if any(p.search(line) for p in patterns):
            signals.append(name)

    if _SEVERITY_FATAL.search(line):
        severity = "fatal"
    elif _SEVERITY_ERROR.search(line) or signals:
        severity = "error"
    elif _SEVERITY_WARNING.search(line):
        severity = "warning"
    else:
        severity = "info"

    return {"severity": severity, "line": line.strip(), "signals": signals}


def parse_pod_logs(raw_logs: str, pod_name: str, max_classified: int = 50) -> dict:
    """Parse raw log text for one pod.

    Args:
        raw_logs:       Raw multiline string from kubectl/Loki.
        pod_name:       Used as the key in the returned dict.
        max_classified: Max number of classified lines to keep (error/warning first).

    Returns:
        {
          pod_name: {
            "error_line_count": int,
            "warning_line_count": int,
            "total_lines": int,
            "classified_lines": [...]
          }
        }
    """
    lines = raw_logs.splitlines()
    total = len(lines)

    classified = [classify_line(l) for l in lines if l.strip()]

    errors   = [c for c in classified if c["severity"] in ("error", "fatal")]
    warnings = [c for c in classified if c["severity"] == "warning"]
    notable  = errors + warnings
    # Pad with info lines if not enough notable ones
    if len(notable) < max_classified:
        notable += [c for c in classified if c["severity"] == "info"][: max_classified - len(notable)]

    return {
        pod_name: {
            "error_line_count":   len(errors),
            "warning_line_count": len(warnings),
            "total_lines":        total,
            "classified_lines":   notable[:max_classified],
        }
    }


def aggregate_pod_logs(pod_logs: dict) -> dict:
    """Build aggregate_signals + dominant_signal from pod_logs dict.

    Args:
        pod_logs: Output of parse_pod_logs (possibly multiple pods merged).

    Returns:
        {
          "aggregate_signals": {"connection_refused": 3, ...},
          "dominant_signal": "connection_refused",
          "pod_logs": pod_logs,
        }
    """
    signal_counts: dict[str, int] = defaultdict(int)

    for pod_data in pod_logs.values():
        for entry in pod_data.get("classified_lines", []):
            for sig in entry.get("signals", []):
                signal_counts[sig] += 1

    dominant = max(signal_counts, key=signal_counts.get) if signal_counts else "none"

    return {
        "aggregate_signals": dict(signal_counts),
        "dominant_signal":   dominant,
        "pod_logs":          pod_logs,
    }


def parse_logs_for_bundle(pod_log_map: dict[str, str]) -> dict:
    """Full pipeline: raw log strings -> bundle-ready logs dict.

    Args:
        pod_log_map: {pod_name: raw_log_text}

    Returns:
        Bundle-compatible logs dict ready for BundleFormatter.
    """
    pod_logs: dict = {}
    for pod_name, raw in pod_log_map.items():
        if raw:
            pod_logs.update(parse_pod_logs(raw, pod_name))

    return aggregate_pod_logs(pod_logs)
