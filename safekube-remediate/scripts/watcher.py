"""
SafeKube Autonomous Watcher

Continuously monitors Kubernetes pods for fault signals and automatically
triggers the LLM agent to investigate and remediate — no manual intervention.

Fault signals detected:
  - OOMKilled           (container terminated reason)
  - CrashLoopBackOff    (waiting reason + restart count)
  - ImagePullBackOff    (waiting reason)
  - ErrImagePull        (waiting reason)
  - CreateContainerConfigError  (missing secret / bad configmap)
  - Pending > 5 min     (scheduling failure / resource exhaustion)

Safety:
  - Per-service cooldown: won't re-trigger the same service within COOLDOWN_SECONDS
  - In-flight dedup: won't start a second investigation if one is already running
  - Max parallel investigations: 3

Usage:
  python scripts/watcher.py
  python scripts/watcher.py --namespace staging --poll-interval 10
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from kubernetes import client as k8s_client, config as kube_config

from src.diagnosis.llm_agent import LLMAgent

# ── Config ────────────────────────────────────────────────────────────────────

POLL_INTERVAL     = 15        # seconds between pod sweeps
COOLDOWN_SECONDS  = 300       # don't re-trigger same service within 5 min
PENDING_TIMEOUT   = 300       # flag pod as faulted if Pending > this many seconds
MAX_PARALLEL      = 3         # max concurrent investigations
RESTART_THRESHOLD = 2         # minimum restarts before CrashLoop triggers

# Fault signals — maps (check_type, value) -> fault_label
FAULT_SIGNALS: dict[tuple, str] = {
    ("waiting",    "CrashLoopBackOff"):           "crashloop",
    ("waiting",    "ImagePullBackOff"):            "image_pull_error",
    ("waiting",    "ErrImagePull"):               "image_pull_error",
    ("waiting",    "CreateContainerConfigError"):  "config_error",
    ("terminated", "OOMKilled"):                   "oomkilled",
}

# ── Incident log ──────────────────────────────────────────────────────────────

INCIDENT_LOG_DIR = Path("logs/incidents")
INCIDENT_LOG_DIR.mkdir(parents=True, exist_ok=True)


def _ts() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S")


def _save_incident(incident: dict):
    """Persist incident record to JSON (learning store)."""
    fname = INCIDENT_LOG_DIR / f"incident_{incident['incident_id']}.json"
    with open(fname, "w") as f:
        json.dump(incident, f, indent=2, default=str)


def _generate_explanation(incident: dict, result: dict, tool_trace: list[str]) -> dict:
    """Build 5-phase explanation for the incident."""
    ctx = incident.get("alert_context", {})
    return {
        "incident_id": incident["incident_id"],
        "summary": (
            f"{incident['signal'].upper()} on {incident['service']}/{incident['namespace']} -> "
            f"Classified as {result.get('fault_type','?')} "
            f"({result.get('confidence',0):.0%} confidence) -> "
            f"Root cause: {result.get('root_cause','?')} -> "
            f"Action: {result.get('action_taken','?')} -> "
            f"Outcome: {result.get('outcome','?').upper()}"
        ),
        "phases": {
            "1_detection": {
                "title": "Detection",
                "signal": incident["signal"],
                "service": incident["service"],
                "namespace": incident["namespace"],
                "restart_count": ctx.get("restart_count", 0),
                "waiting_reason": ctx.get("waiting_reason"),
                "terminated_reason": ctx.get("terminated_reason"),
                "memory_limit": ctx.get("memory_limit"),
                "detected_at": incident["detected_at"],
            },
            "2_investigation": {
                "title": "Investigation",
                "tool_calls_made": result.get("tool_calls_made", 0),
                "tool_trace": tool_trace,
                "model": "o4-mini",
            },
            "3_classification": {
                "title": "Classification",
                "fault_type": result.get("fault_type"),
                "confidence": result.get("confidence"),
                "reasoning": result.get("reasoning"),
            },
            "4_action": {
                "title": "Action",
                "action_taken": result.get("action_taken"),
                "outcome": result.get("outcome"),
            },
            "5_outcome": {
                "title": "Outcome",
                "outcome": result.get("outcome"),
                "mttr_seconds": incident.get("mttr_seconds"),
                "resolved_at": incident.get("resolved_at"),
            },
        },
    }


# ── Fault detector ────────────────────────────────────────────────────────────

class FaultDetector:
    """Polls K8s pods and emits fault signals."""

    def __init__(self, namespace: str):
        self.namespace = namespace
        self._pending_since: dict[str, float] = {}  # pod_name -> first_seen_pending_ts

    def scan(self) -> list[dict]:
        """Return list of detected faults this sweep. Each entry is a fault dict."""
        faults = []
        try:
            v1 = k8s_client.CoreV1Api()
            pods = v1.list_namespaced_pod(self.namespace)
        except Exception as e:
            print(f"[{_ts()}] ERROR scanning pods: {e}")
            return faults

        for pod in pods.items:
            service = (pod.metadata.labels or {}).get("app")
            if not service:
                continue

            pod_name = pod.metadata.name
            phase    = pod.status.phase or "Unknown"

            # ── Pending timeout ────────────────────────────────────────────
            if phase == "Pending":
                first_seen = self._pending_since.setdefault(pod_name, time.time())
                if time.time() - first_seen > PENDING_TIMEOUT:
                    faults.append({
                        "service": service,
                        "pod":     pod_name,
                        "signal":  "pending_timeout",
                        "context": {"waiting_reason": "Pending"},
                    })
            else:
                self._pending_since.pop(pod_name, None)

            # ── Container status signals ───────────────────────────────────
            for cs in (pod.status.container_statuses or []):
                restarts = cs.restart_count or 0

                # Waiting state
                if cs.state and cs.state.waiting:
                    reason = cs.state.waiting.reason or ""
                    signal = FAULT_SIGNALS.get(("waiting", reason))
                    if signal:
                        if signal == "crashloop" and restarts < RESTART_THRESHOLD:
                            continue
                        ctx: dict = {"waiting_reason": reason, "restart_count": restarts}
                        if cs.last_state and cs.last_state.terminated:
                            ctx["terminated_reason"] = cs.last_state.terminated.reason
                        faults.append({
                            "service": service,
                            "pod":     pod_name,
                            "signal":  signal,
                            "context": ctx,
                        })

                # Last terminated state
                if cs.last_state and cs.last_state.terminated:
                    reason = cs.last_state.terminated.reason or ""
                    signal = FAULT_SIGNALS.get(("terminated", reason))
                    if signal and restarts >= RESTART_THRESHOLD:
                        ctx = {
                            "terminated_reason": reason,
                            "restart_count": restarts,
                        }
                        faults.append({
                            "service": service,
                            "pod":     pod_name,
                            "signal":  signal,
                            "context": ctx,
                        })

        return faults


# ── Watcher ───────────────────────────────────────────────────────────────────

class Watcher:
    def __init__(self, namespace: str, poll_interval: int = POLL_INTERVAL):
        self.namespace     = namespace
        self.poll_interval = poll_interval
        self.detector      = FaultDetector(namespace)
        self.agent         = LLMAgent()
        self.executor      = ThreadPoolExecutor(max_workers=MAX_PARALLEL)

        # Dedup state
        self._cooldowns:   dict[str, float] = {}   # service -> last_triggered_ts
        self._in_flight:   set[str]         = set() # services currently under investigation
        self._lock         = threading.Lock()

        # Stats
        self._total_detected  = 0
        self._total_resolved  = 0
        self._total_escalated = 0

    def _should_trigger(self, service: str) -> bool:
        with self._lock:
            if service in self._in_flight:
                return False
            last = self._cooldowns.get(service, 0)
            if time.time() - last < COOLDOWN_SECONDS:
                return False
            return True

    def _mark_triggered(self, service: str):
        with self._lock:
            self._in_flight.add(service)
            self._cooldowns[service] = time.time()

    def _mark_done(self, service: str):
        with self._lock:
            self._in_flight.discard(service)

    def _investigate(self, fault: dict):
        """Run in thread pool — full investigation + learning + explainability."""
        service   = fault["service"]
        signal    = fault["signal"]
        ctx       = fault["context"]
        incident_id = str(uuid.uuid4())[:8]
        detected_at = datetime.now(timezone.utc).isoformat()
        t_start     = time.time()

        print(f"\n[{_ts()}] INVESTIGATING  {service}/{self.namespace}  signal={signal}")

        # Enrich context with memory limit
        try:
            apps = k8s_client.AppsV1Api()
            dep  = apps.read_namespaced_deployment(service, self.namespace)
            for c in (dep.spec.template.spec.containers or []):
                lim = (c.resources.limits or {}) if c.resources else {}
                if lim.get("memory"):
                    ctx["memory_limit"] = lim["memory"]
        except Exception:
            pass

        # Capture tool trace for explainability
        tool_trace: list[str] = []
        original_execute = self.agent._execute_tool

        def traced_execute(name, args):
            result = original_execute(name, args)
            tool_trace.append(f"{name}({', '.join(f'{k}={v!r}' for k,v in args.items())})")
            return result

        self.agent._execute_tool = traced_execute

        try:
            result = self.agent.investigate(
                service=service,
                namespace=self.namespace,
                alert_context=ctx,
                verbose=True,
            )
        finally:
            self.agent._execute_tool = original_execute

        mttr = round(time.time() - t_start, 1)
        outcome = result.get("outcome", "unknown")

        # ── Print result ───────────────────────────────────────────────────
        status_icon = {"success": "RESOLVED", "escalate": "ESCALATED",
                       "failed": "FAILED", "no_action": "NO ACTION"}.get(outcome, outcome.upper())
        print(f"\n[{_ts()}] {status_icon}  {service}  fault={result.get('fault_type')}  "
              f"action={result.get('action_taken','?')}  MTTR={mttr}s")
        print(f"         root_cause: {result.get('root_cause','?')}")

        # ── Learning store (JSON) ──────────────────────────────────────────
        incident = {
            "incident_id":    incident_id,
            "service":        service,
            "namespace":      self.namespace,
            "signal":         signal,
            "fault_type":     result.get("fault_type"),
            "root_cause":     result.get("root_cause"),
            "action_taken":   result.get("action_taken"),
            "outcome":        outcome,
            "confidence":     result.get("confidence", 0),
            "tool_calls":     result.get("tool_calls_made", 0),
            "mttr_seconds":   mttr,
            "detected_at":    detected_at,
            "resolved_at":    datetime.now(timezone.utc).isoformat(),
            "alert_context":  ctx,
        }
        _save_incident(incident)

        # ── Explainability ─────────────────────────────────────────────────
        explanation = _generate_explanation(incident, result, tool_trace)
        exp_path = INCIDENT_LOG_DIR / f"explanation_{incident_id}.json"
        with open(exp_path, "w") as f:
            json.dump(explanation, f, indent=2, default=str)

        print(f"         incident_id={incident_id}  "
              f"saved: logs/incidents/incident_{incident_id}.json")
        print(f"         explanation: logs/incidents/explanation_{incident_id}.json")

        # ── Stats ──────────────────────────────────────────────────────────
        with self._lock:
            self._total_detected += 1
            if outcome == "success":
                self._total_resolved += 1
            elif outcome == "escalate":
                self._total_escalated += 1

        self._mark_done(service)

    def run(self):
        """Main watcher loop."""
        print(f"\nSafeKube Autonomous Watcher")
        print(f"Namespace   : {self.namespace}")
        print(f"Poll every  : {self.poll_interval}s")
        print(f"Cooldown    : {COOLDOWN_SECONDS}s per service")
        print(f"Max parallel: {MAX_PARALLEL}")
        print(f"Incident log: {INCIDENT_LOG_DIR}/")
        print(f"\n[{_ts()}] Watching... (Ctrl+C to stop)\n")

        sweep = 0
        try:
            while True:
                faults = self.detector.scan()

                for fault in faults:
                    service = fault["service"]
                    if self._should_trigger(service):
                        self._mark_triggered(service)
                        print(f"[{_ts()}] FAULT  {service}/{self.namespace}  "
                              f"signal={fault['signal']}  "
                              f"restarts={fault['context'].get('restart_count',0)}")
                        self.executor.submit(self._investigate, fault)

                sweep += 1
                if sweep % 20 == 0:  # Print stats every 5 min
                    print(f"\n[{_ts()}] Stats: "
                          f"detected={self._total_detected}  "
                          f"resolved={self._total_resolved}  "
                          f"escalated={self._total_escalated}\n")

                time.sleep(self.poll_interval)

        except KeyboardInterrupt:
            print(f"\n[{_ts()}] Stopping watcher.")
            print(f"Final stats: detected={self._total_detected}  "
                  f"resolved={self._total_resolved}  "
                  f"escalated={self._total_escalated}")
            self.executor.shutdown(wait=False)


# ── Entry point ───────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--namespace",     default="staging")
    parser.add_argument("--poll-interval", type=int, default=POLL_INTERVAL)
    args = parser.parse_args()

    try:
        kube_config.load_incluster_config()
    except Exception:
        kube_config.load_kube_config()

    Watcher(
        namespace=args.namespace,
        poll_interval=args.poll_interval,
    ).run()


if __name__ == "__main__":
    main()
