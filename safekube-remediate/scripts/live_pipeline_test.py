"""
SafeKube Live Pipeline Test — agentic end-to-end run.

Injects an alert context and watches the LLM agent investigate + remediate live.
The agent calls K8s and Prometheus tools autonomously until it resolves the issue.

Usage:
  python scripts/live_pipeline_test.py
  python scripts/live_pipeline_test.py --service cartservice --namespace staging
  python scripts/live_pipeline_test.py --no-wait
"""

import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from kubernetes import client as k8s_client, config as kube_config

from src.diagnosis.llm_agent import LLMAgent


def load_k8s():
    try:
        kube_config.load_incluster_config()
    except Exception:
        kube_config.load_kube_config()


def get_initial_alert_context(service: str, namespace: str) -> dict:
    """Minimal alert seed — the agent gathers the rest itself via tools."""
    ctx = {}
    try:
        v1 = k8s_client.CoreV1Api()
        pods = v1.list_namespaced_pod(namespace, label_selector=f"app={service}")
        for pod in pods.items:
            for cs in (pod.status.container_statuses or []):
                if cs.restart_count:
                    ctx["restart_count"] = cs.restart_count
                if cs.last_state and cs.last_state.terminated:
                    ctx["terminated_reason"] = cs.last_state.terminated.reason
                if cs.state and cs.state.waiting:
                    ctx["waiting_reason"] = cs.state.waiting.reason
            try:
                apps = k8s_client.AppsV1Api()
                dep = apps.read_namespaced_deployment(service, namespace)
                for c in (dep.spec.template.spec.containers or []):
                    lim = (c.resources.limits or {}) if c.resources else {}
                    if lim.get("memory"):
                        ctx["memory_limit"] = lim["memory"]
            except Exception:
                pass
            break
    except Exception as e:
        ctx["extra"] = f"Note: Could not pre-fetch context: {e}"
    return ctx


def wait_for_pod_ready(service: str, namespace: str, timeout: int = 90) -> bool:
    v1 = k8s_client.CoreV1Api()
    start = time.time()
    while time.time() - start < timeout:
        try:
            pods = v1.list_namespaced_pod(namespace, label_selector=f"app={service}")
            for pod in pods.items:
                conditions = pod.status.conditions or []
                if any(c.type == "Ready" and c.status == "True" for c in conditions):
                    return True
        except Exception:
            pass
        time.sleep(5)
    return False


def print_pod_state(service: str, namespace: str, label: str = ""):
    v1 = k8s_client.CoreV1Api()
    pods = v1.list_namespaced_pod(namespace, label_selector=f"app={service}")
    print(f"  Pod state {label}:")
    for pod in pods.items:
        phase = pod.status.phase or "Unknown"
        restarts = max(
            (cs.restart_count or 0) for cs in (pod.status.container_statuses or [])
        ) if pod.status.container_statuses else 0
        conditions = pod.status.conditions or []
        ready = any(c.type == "Ready" and c.status == "True" for c in conditions)
        waiting = next(
            (cs.state.waiting.reason for cs in (pod.status.container_statuses or [])
             if cs.state and cs.state.waiting),
            None
        )
        line = f"    {pod.metadata.name}: {phase} ready={ready} restarts={restarts}"
        if waiting:
            line += f" ({waiting})"
        print(line)


def sep(title: str):
    print(f"\n{'='*60}")
    print(f"  {title}")
    print(f"{'='*60}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--service",   default="cartservice")
    parser.add_argument("--namespace", default="staging")
    parser.add_argument("--no-wait",   action="store_true")
    parser.add_argument("--alert",     default="", help="Alert symptom to pass as initial context")
    args = parser.parse_args()

    print(f"\nSafeKube Agentic Pipeline")
    print(f"Target  : {args.service} / {args.namespace}")
    print(f"Model   : gpt-4o-mini  |  Max tool calls: 10")

    load_k8s()

    # Stage 1: minimal alert seed
    sep("STAGE 1 - Alert Context")
    ctx = get_initial_alert_context(args.service, args.namespace)
    if args.alert:
        ctx["extra"] = args.alert
    for k, v in ctx.items():
        print(f"  {k}: {v}")
    print()
    print_pod_state(args.service, args.namespace, "(before)")

    # Stage 2: agentic investigation
    sep("STAGE 2 - Agent Investigation + Remediation")
    print("  Tool call trace:\n")

    agent = LLMAgent()
    result = agent.investigate(
        service=args.service,
        namespace=args.namespace,
        alert_context=ctx,
        verbose=True,
    )

    # Stage 3: result
    sep("STAGE 3 - Result")
    print(f"  Fault type   : {result.get('fault_type')}")
    print(f"  Root cause   : {result.get('root_cause')}")
    print(f"  Action taken : {result.get('action_taken')}")
    print(f"  Outcome      : {result.get('outcome')}")
    print(f"  Confidence   : {result.get('confidence', 0):.0%}")
    print(f"  Tool calls   : {result.get('tool_calls_made', 0)}")
    print(f"  Reasoning    : {result.get('reasoning', '')[:250]}")

    # Stage 4: verify
    if not args.no_wait and result.get("outcome") == "success":
        sep("STAGE 4 - Verification")
        print("  Waiting up to 90s for pod to become Ready...")
        recovered = wait_for_pod_ready(args.service, args.namespace, timeout=90)
        print()
        print_pod_state(args.service, args.namespace, "(after)")
        status = "RECOVERED" if recovered else "PENDING (still rolling out)"
        print(f"\n  Final: {status}")
    elif result.get("outcome") == "escalate":
        print("\n  ESCALATE — needs manual review.")


if __name__ == "__main__":
    main()
