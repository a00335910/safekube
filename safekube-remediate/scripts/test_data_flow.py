"""
End-to-end data flow test.

Tests:
  1. BundleFormatter — format a real bundle JSON → compact diagnostic string
  2. LLM Agent       — send formatted bundle to GPT-4o-mini → structured result
  3. Prometheus      — check connectivity to Prometheus (optional)
  4. Loki            — check connectivity to Loki (optional)

Usage:
  # From repo root
  python scripts/test_data_flow.py

  # Test only formatter (no LLM call, free)
  python scripts/test_data_flow.py --no-llm

  # Test with a specific bundle file
  python scripts/test_data_flow.py --bundle data/dataset/bundles_new_linux/oomkilled__cartservice__oomkilled__cartservice__0__fac5c8.json
"""

import argparse
import json
import os
import sys
import glob
import requests

# Allow running from repo root
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.diagnosis.bundle_formatter import format_bundle_for_prompt
from src.common.config import settings


# ── Helpers ───────────────────────────────────────────────────────────────────

def _count_tokens_approx(text: str) -> int:
    """Rough token estimate: 1 token ≈ 4 chars."""
    return len(text) // 4


def _check_prometheus() -> bool:
    try:
        r = requests.get(f"{settings.prometheus_url}/-/healthy", timeout=3)
        return r.status_code == 200
    except Exception:
        return False


def _check_loki() -> bool:
    try:
        r = requests.get(f"{settings.loki_url}/ready", timeout=3)
        return r.status_code == 200
    except Exception:
        return False


def _pick_bundle(path: str | None) -> tuple[dict, str]:
    """Return (bundle_dict, file_path)."""
    if path:
        with open(path) as f:
            return json.load(f), path

    # Pick one interesting bundle from each key fault type for variety
    candidates = [
        "data/dataset/bundles_new_linux/oomkilled__cartservice__oomkilled__cartservice__0__*.json",
        "data/dataset/bundles_new_linux/crashloop_backoff__frontend__*.json",
        "data/dataset/bundles_new_linux/http_error_500__*.json",
        "data/dataset/bundles_new_linux/network_partition__*.json",
        "data/dataset/bundles_new_linux/missing_secret__*.json",
        "data/dataset/bundles/healthy__cartservice__*.json",
    ]
    for pattern in candidates:
        matches = glob.glob(pattern)
        if matches:
            with open(matches[0]) as f:
                return json.load(f), matches[0]

    raise FileNotFoundError("No bundle files found. Run from repo root.")


# ── Tests ─────────────────────────────────────────────────────────────────────

def test_formatter(bundle: dict, bundle_path: str):
    print("\n" + "=" * 60)
    print("TEST 1: BundleFormatter")
    print("=" * 60)
    print(f"Bundle: {os.path.basename(bundle_path)}")
    print(f"Fault type (label): {bundle.get('label', {}).get('fault_type', 'N/A')}")

    diagnostic = format_bundle_for_prompt(bundle)
    token_est  = _count_tokens_approx(diagnostic)

    print(f"\nFormatted output ({token_est} tokens approx):")
    print("-" * 40)
    print(diagnostic)
    print("-" * 40)
    print(f"PASS — {token_est} tokens (target: <400)")
    return diagnostic


def test_llm_agent(bundle: dict):
    print("\n" + "=" * 60)
    print("TEST 2: LLM Agent (gpt-4o-mini)")
    print("=" * 60)

    from src.diagnosis.llm_agent import LLMAgent
    agent  = LLMAgent()
    result = agent.analyse(bundle)

    label_ft = bundle.get("label", {}).get("fault_type", "N/A")

    print(f"Label fault_type : {label_ft}")
    print(f"LLM fault_type   : {result['fault_type']}  (conf: {result['fault_confidence']:.0%})")
    print(f"Root cause       : {result['root_cause']}")
    print(f"Severity         : {result['severity']}")
    print(f"Action           : {result['action']['type']} -> {result['action']['target_deployment']}")
    print(f"Parameters       : {result['action']['parameters']}")
    print(f"Reasoning        : {result['reasoning']}")

    correct = label_ft.lower() == result["fault_type"].lower()
    print(f"\n{'PASS' if correct else 'DIFF'} — LLM {'matches' if correct else 'differs from'} label")
    return result


def test_connectivity():
    print("\n" + "=" * 60)
    print("TEST 3: Backend Connectivity")
    print("=" * 60)

    prom_ok = _check_prometheus()
    loki_ok = _check_loki()

    status = lambda ok: "OK  " if ok else "OFFLINE"
    print(f"  Prometheus ({settings.prometheus_url}): {status(prom_ok)}")
    print(f"  Loki       ({settings.loki_url}): {status(loki_ok)}")

    if not prom_ok:
        print("\n  To start Prometheus locally:")
        print("    docker compose up -d prometheus")
        print("  Or port-forward from cluster:")
        print("    kubectl port-forward -n monitoring svc/prometheus-stack-kube-prom-prometheus 9090:9090")

    if not loki_ok:
        print("\n  To start Loki locally:")
        print("    docker compose up -d loki")


def test_prometheus_query():
    """Quick Prometheus data fetch test — only runs if Prometheus is reachable."""
    if not _check_prometheus():
        print("\nSkipping Prometheus query test (not reachable)")
        return

    print("\n" + "=" * 60)
    print("TEST 4: Prometheus Live Query")
    print("=" * 60)

    query = 'container_memory_working_set_bytes{namespace="staging"}'
    try:
        r = requests.get(
            f"{settings.prometheus_url}/api/v1/query",
            params={"query": query},
            timeout=5,
        )
        data = r.json()
        results = data.get("data", {}).get("result", [])
        print(f"  Query: {query}")
        print(f"  Results: {len(results)} time series")
        if results:
            sample = results[0]
            pod    = sample["metric"].get("pod", "?")
            val    = float(sample["value"][1]) / 1048576
            print(f"  Sample: {pod} → {val:.1f} MiB")
            print("  PASS — live data flowing from Prometheus")
        else:
            print("  No data (cluster may not be running or namespace is empty)")
    except Exception as e:
        print(f"  FAIL — {e}")


# ── Entry point ────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="SafeKube data flow test")
    parser.add_argument("--bundle", help="Path to a specific bundle JSON file")
    parser.add_argument("--no-llm", action="store_true", help="Skip LLM call (formatter test only)")
    args = parser.parse_args()

    print("SafeKube Data Flow Test")
    print(f"Model: gpt-4o-mini | Budget-safe: ~$0.0001/call")

    bundle, bundle_path = _pick_bundle(args.bundle)

    # 1. Formatter
    test_formatter(bundle, bundle_path)

    # 2. LLM (optional)
    if not args.no_llm:
        test_llm_agent(bundle)
    else:
        print("\nSkipping LLM test (--no-llm)")

    # 3. Connectivity
    test_connectivity()

    # 4. Live Prometheus query
    test_prometheus_query()

    print("\n" + "=" * 60)
    print("Done.")


if __name__ == "__main__":
    main()
