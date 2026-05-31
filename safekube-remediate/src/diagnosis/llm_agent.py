"""
SafeKube LLM Agent — autonomous investigation + remediation via OpenAI tool-calling.

Flow:
  1. Receive alert context (service, namespace, trigger signals)
  2. LLM decides which tools to call to investigate
  3. Tools execute and return results back to LLM
  4. LLM continues until it has enough context to act
  5. LLM calls a write tool (increase_memory, restart, etc.) to fix the issue
  6. LLM verifies the fix via get_pod_status
  7. Returns structured final result

Max iterations: 10 tool calls per investigation.
"""

from __future__ import annotations
import asyncio
import sys
import concurrent.futures
import json
import logging
import os
import time
import uuid as _uuid
import yaml
from datetime import datetime, timezone
from typing import Optional

from openai import OpenAI

from src.common.config import settings
from src.diagnosis import agent_tools
from src.decision.risk_scorer import RiskScorer


# ── Incident Memory ────────────────────────────────────────────────────────────

class IncidentMemory:
    """
    Lightweight file-backed store of past incidents per service.
    Used to inject prior remediation context into the alert message — if cartservice
    was OOMKilled yesterday and fixed with increase_memory(256Mi), the agent knows
    immediately instead of re-deriving it.
    """
    _path = "data/incident_memory.json"

    def _load(self) -> dict:
        try:
            with open(self._path) as f:
                return json.load(f)
        except Exception:
            return {}

    def record(self, service: str, fault_type: str, action_taken: str, outcome: str) -> None:
        data = self._load()
        data.setdefault(service, []).append({
            "fault_type":   fault_type,
            "action_taken": action_taken,
            "outcome":      outcome,
            "at":           datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        })
        data[service] = data[service][-10:]   # keep last 10 per service
        os.makedirs(os.path.dirname(self._path), exist_ok=True)
        with open(self._path, "w") as f:
            json.dump(data, f, indent=2)

    def get_prior(self, service: str) -> Optional[str]:
        """Return a one-line summary of the last relevant incident on this service."""
        entries = self._load().get(service, [])
        if not entries:
            return None
        successes = [e for e in entries if e["outcome"] == "success"]
        if successes:
            last = successes[-1]
            return (f"Last successful fix on {service} ({last['at']}): "
                    f"{last['action_taken']} — fault was {last['fault_type']}")
        last = entries[-1]
        return (f"Last incident on {service} ({last['at']}): "
                f"{last['fault_type']} → {last['outcome']}")

logger = logging.getLogger("diagnosis.llm_agent")

MAX_ITERATIONS = 10
MODEL = "o4-mini"

# Inherent risk of each write action (not fault-specific — action-level property)
ACTION_RISK_VALUES: dict[str, float] = {
    # Low risk — targeted, easily reversible
    "increase_memory":       0.25,
    "increase_cpu":          0.25,
    "fix_env_var":           0.30,
    "scale_up":              0.35,
    "fix_readiness_probe":   0.35,
    "fix_liveness_probe":    0.35,
    "patch_hpa":             0.35,
    "patch_resource_quota":  0.35,
    "uncordon_node":         0.35,
    # Medium risk — broader impact or harder to reverse
    "fix_image":             0.40,
    "fix_service_selector":  0.40,
    "delete_network_policy": 0.45,
    "delete_chaos_object":   0.40,
    "restart_deployment":    0.45,
    "rollback_deployment":   0.50,
    # High risk — cluster-wide or destructive
    "drain_node":            0.85,
    # No-op
    "collect_diagnostics":   0.05,
}

SYSTEM_PROMPT = """You are SafeKube, an autonomous Kubernetes Site Reliability Agent.

Your mission: investigate the alert, identify the root cause, and fix it with minimal disruption.

## Investigation strategy
The alert already includes pre-fetched pod state, recent events, and resource config.
Start your reasoning from that data — do NOT re-fetch what is already provided.
1. Read the pre-fetched context in the alert carefully before calling any tool.
2. If the root cause is already clear from the alert context, act immediately.
3. Use tools only to gather evidence that is missing from the alert — logs, Prometheus, endpoints.
4. Query Prometheus only for metric trends you cannot get from events or logs.

## Root cause vs symptom reasoning
Pods crash or become not-ready for many reasons. Before acting on the alerted service, ask:
- Could this symptom be caused by an upstream dependency? (e.g. cartservice crashes because redis is down)
- Are other services also degraded? If yes, find the root service first — the alert context shows "Other degraded services".
- Connection errors in logs almost always mean a dependency problem, not the reported service itself.
- Fix the root cause, not the symptom. Do not restart a service whose logs show it can't reach another service.

## Confidence and safety
- Every write tool requires a `confidence` parameter (0.0 to 1.0).
- Set confidence based on the evidence you have collected. Be honest.
- If your confidence is below 0.75, use collect_diagnostics instead of a write tool.
- The safety layer will block actions with insufficient evidence.
- If a previous attempt failed (provided in context), try a different tool or approach.
  The key findings from the previous attempt are provided — do not re-collect that data.

## Rules
- The alert already contains pod status and events. Do NOT call get_pod_status or get_k8s_events as your first tool — start from the provided context.
- After applying a fix, call get_pod_status ONCE to confirm the rollout started, then conclude immediately.
  Do NOT call any more tools after that status check.
  If any pod exists for the service in Running, Pending, or ContainerCreating phase — conclude success.
  ready=False on a newly started pod is NORMAL startup behaviour, not a failure.
  Specifically: after scale_up, if at least one pod is present in any phase, conclude success immediately.
- Never restart a deployment unless logs show a transient error (not a config/limit issue).
- Always prefer targeted fixes (fix_env_var, increase_memory) over restarts or rollbacks.
- Max 10 tool calls total. If still uncertain at iteration 8, use collect_diagnostics.
- Do not keep investigating after a fix is applied — one post-fix status check is enough.

## Final response
When done, respond with ONLY valid JSON (no markdown, no extra text):
{
  "fault_type": "<oomkilled|crashloop|image_pull_error|connection_refused|config_error|cpu_throttling|probe_failure|hpa_issue|node_pressure|missing_secret|unknown>",
  "root_cause": "<one sentence explanation — if the fault type is unknown, describe what you observed precisely>",
  "action_taken": "<what tool you called and what it changed>",
  "outcome": "<success|failed|escalate|no_action>",
  "confidence": <0.0-1.0>,
  "reasoning": "<brief reasoning chain>"
}"""

# ── OpenAI tool schemas ────────────────────────────────────────────────────────

TOOLS: list[dict] = [
    {
        "type": "function",
        "function": {
            "name": "get_pod_status",
            "description": "Get current status of all pods for a service: phase, ready state, restart count, waiting/terminated reasons.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace": {"type": "string", "description": "Kubernetes namespace"},
                    "service":   {"type": "string", "description": "Service/deployment name (app label)"},
                },
                "required": ["namespace", "service"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_pod_logs",
            "description": "Get recent log lines from a pod container. Use previous=true for crash-looping pods (gets logs from the last terminated container — critical for diagnosis). Use container=<name> to fetch logs from a specific init container when pod is stuck in Init:CrashLoopBackOff or PodInitializing — get_resource_config shows init container names.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace": {"type": "string"},
                    "pod_name":  {"type": "string", "description": "Exact pod name (e.g. cartservice-abc123-xyz)"},
                    "previous":  {"type": "boolean", "description": "Get logs from previous (terminated) container. Use true for CrashLoopBackOff."},
                    "tail":      {"type": "integer", "description": "Number of log lines to return (default 80)", "default": 80},
                    "container": {"type": "string", "description": "Specific container name (use for init containers when pod is PodInitializing). Leave empty for main container."},
                },
                "required": ["namespace", "pod_name"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_k8s_events",
            "description": "Get recent Kubernetes events for a service. OOMKilling events contain exact RSS memory at kill time — always check this first for memory-related faults.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace": {"type": "string"},
                    "service":   {"type": "string"},
                    "limit":     {"type": "integer", "description": "Max events to return (default 20)", "default": 20},
                },
                "required": ["namespace", "service"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "query_prometheus",
            "description": "Run a PromQL query against Prometheus. Use for metric trends (CPU, memory over time). For instant snapshot use window_minutes=0.",
            "parameters": {
                "type": "object",
                "properties": {
                    "promql":         {"type": "string", "description": "PromQL expression"},
                    "window_minutes": {"type": "integer", "description": "Time window in minutes for range query. 0 = instant.", "default": 5},
                },
                "required": ["promql"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "query_loki",
            "description": (
                "Query Loki for historical application logs using LogQL. "
                "Use this for network faults, connection errors, timeouts, retries, "
                "and HTTP errors that don't show in K8s events or pod status. "
                "Especially useful when K8s API shows a healthy pod but the service is degraded. "
                "Examples: '{app=\"cartservice\"} |= \"connection refused\"', "
                "'{app=\"frontend\"} |= \"error\" | json | status >= 500', "
                "'{namespace=\"staging\"} |= \"timeout\"'"
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "logql":          {"type": "string", "description": "LogQL query string"},
                    "window_minutes": {"type": "integer", "description": "How far back to search in minutes. Default 5.", "default": 5},
                    "limit":          {"type": "integer", "description": "Max log lines to return. Default 50.", "default": 50},
                },
                "required": ["logql"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_resource_config",
            "description": "Get resource limits, requests, replicas, image, and env vars for a deployment.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":  {"type": "string"},
                    "deployment": {"type": "string"},
                },
                "required": ["namespace", "deployment"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_service_endpoints",
            "description": "Get service selector, endpoints, and ports. Use for connection refused faults to check if the upstream has ready backends.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace": {"type": "string"},
                    "service":   {"type": "string"},
                },
                "required": ["namespace", "service"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_node_status",
            "description": "Get node conditions (MemoryPressure, DiskPressure, Ready) for nodes running this service.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace": {"type": "string"},
                    "service":   {"type": "string"},
                },
                "required": ["namespace", "service"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "list_pods_in_namespace",
            "description": "List all pods in the namespace with their status. Use to detect cascade failures — multiple services crashing together.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace": {"type": "string"},
                },
                "required": ["namespace"],
            },
        },
    },
    # ── WRITE TOOLS (require confidence parameter) ────────────────────────────
    {
        "type": "function",
        "function": {
            "name": "increase_memory",
            "description": "Increase memory limit for a deployment. Use for OOMKilled faults. Requires confidence based on evidence collected.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":   {"type": "string"},
                    "deployment":  {"type": "string"},
                    "new_limit":   {"type": "string", "description": "New memory limit e.g. '256Mi', '1Gi'"},
                    "new_request": {"type": "string", "description": "New memory request (optional, defaults to 50% of limit)"},
                    "confidence":  {"type": "number", "description": "Your confidence 0.0-1.0 based on evidence. Below 0.75 will be blocked."},
                },
                "required": ["namespace", "deployment", "new_limit", "confidence"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "increase_cpu",
            "description": "Increase CPU limit for a deployment. Use for CPU throttling faults.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":   {"type": "string"},
                    "deployment":  {"type": "string"},
                    "new_limit":   {"type": "string", "description": "New CPU limit e.g. '500m', '2'"},
                    "new_request": {"type": "string", "description": "New CPU request (optional)"},
                    "confidence":  {"type": "number", "description": "Your confidence 0.0-1.0 based on evidence."},
                },
                "required": ["namespace", "deployment", "new_limit", "confidence"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "scale_up",
            "description": "Scale a deployment to more replicas.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":  {"type": "string"},
                    "deployment": {"type": "string"},
                    "replicas":   {"type": "integer"},
                    "confidence": {"type": "number", "description": "Your confidence 0.0-1.0."},
                },
                "required": ["namespace", "deployment", "replicas", "confidence"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "restart_deployment",
            "description": "Trigger a rolling restart. Use only for transient errors, not config/limit issues.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":  {"type": "string"},
                    "deployment": {"type": "string"},
                    "confidence": {"type": "number", "description": "Your confidence 0.0-1.0."},
                },
                "required": ["namespace", "deployment", "confidence"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "rollback_deployment",
            "description": "Roll back to previous revision. Use when a recent bad deployment is causing failures.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":  {"type": "string"},
                    "deployment": {"type": "string"},
                    "confidence": {"type": "number", "description": "Your confidence 0.0-1.0."},
                },
                "required": ["namespace", "deployment", "confidence"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "fix_image",
            "description": "Update the container image. Use only if you know the correct image tag.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":  {"type": "string"},
                    "deployment": {"type": "string"},
                    "new_image":  {"type": "string"},
                    "confidence": {"type": "number", "description": "Your confidence 0.0-1.0."},
                },
                "required": ["namespace", "deployment", "new_image", "confidence"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "fix_env_var",
            "description": "Set or update an environment variable. Use for wrong addresses, bad hostnames, misconfigured URLs.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":  {"type": "string"},
                    "deployment": {"type": "string"},
                    "env_var":    {"type": "string", "description": "Env var name e.g. 'REDIS_ADDR'"},
                    "new_value":  {"type": "string", "description": "Correct value e.g. 'redis-cart:6379'"},
                    "confidence": {"type": "number", "description": "Your confidence 0.0-1.0."},
                },
                "required": ["namespace", "deployment", "env_var", "new_value", "confidence"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "fix_readiness_probe",
            "description": "Fix a misconfigured readiness probe (wrong path, port, or timing). Use when pods never become Ready despite app running fine.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":             {"type": "string"},
                    "deployment":            {"type": "string"},
                    "path":                  {"type": "string", "description": "HTTP probe path e.g. '/healthz'"},
                    "port":                  {"type": "integer", "description": "Probe port"},
                    "initial_delay_seconds": {"type": "integer"},
                    "period_seconds":        {"type": "integer"},
                    "failure_threshold":     {"type": "integer"},
                    "confidence":            {"type": "number", "description": "Your confidence 0.0-1.0."},
                },
                "required": ["namespace", "deployment", "confidence"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "fix_liveness_probe",
            "description": "Fix an overly aggressive liveness probe causing unnecessary restarts.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":             {"type": "string"},
                    "deployment":            {"type": "string"},
                    "path":                  {"type": "string"},
                    "port":                  {"type": "integer"},
                    "initial_delay_seconds": {"type": "integer"},
                    "period_seconds":        {"type": "integer"},
                    "failure_threshold":     {"type": "integer"},
                    "confidence":            {"type": "number", "description": "Your confidence 0.0-1.0."},
                },
                "required": ["namespace", "deployment", "confidence"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "patch_hpa",
            "description": "Update a HorizontalPodAutoscaler (min/max replicas, target CPU). Use for HPA misconfiguration faults.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":          {"type": "string"},
                    "deployment":         {"type": "string"},
                    "min_replicas":       {"type": "integer"},
                    "max_replicas":       {"type": "integer"},
                    "target_cpu_percent": {"type": "integer"},
                    "confidence":         {"type": "number", "description": "Your confidence 0.0-1.0."},
                },
                "required": ["namespace", "deployment", "confidence"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "drain_node",
            "description": "Cordon and drain the node running this service. HIGH BLAST RADIUS — use only for confirmed node MemoryPressure or DiskPressure.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":  {"type": "string"},
                    "service":    {"type": "string"},
                    "confidence": {"type": "number", "description": "Your confidence 0.0-1.0. Must be >= 0.9 for node drain."},
                },
                "required": ["namespace", "service", "confidence"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "fix_service_selector",
            "description": "Fix a Kubernetes Service selector. Use when connection refused but pods are healthy — service may not be routing to the right pods.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":       {"type": "string"},
                    "service":         {"type": "string"},
                    "selector_key":    {"type": "string", "description": "Label key e.g. 'app'"},
                    "selector_value":  {"type": "string", "description": "Correct label value e.g. 'cartservice'"},
                    "confidence":      {"type": "number", "description": "Your confidence 0.0-1.0."},
                },
                "required": ["namespace", "service", "selector_key", "selector_value", "confidence"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "collect_diagnostics",
            "description": "Safe fallback — collect diagnostic info without any cluster changes. Use when fault is unclear or confidence is too low.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":  {"type": "string"},
                    "deployment": {"type": "string"},
                },
                "required": ["namespace", "deployment"],
            },
        },
    },
    # ── NETWORK DIAGNOSTIC TOOLS ──────────────────────────────────────────────
    {
        "type": "function",
        "function": {
            "name": "get_network_policies",
            "description": "List NetworkPolicy objects and which ones target this service's pods. Use to diagnose network_policy_block faults where deny-all policies block traffic.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace": {"type": "string"},
                    "service":   {"type": "string"},
                },
                "required": ["namespace", "service"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "check_pod_connectivity",
            "description": "Test live TCP connectivity from inside a pod to a target host:port. Returns REACHABLE or UNREACHABLE with timing. Use for network_partition, latency, and packet_loss faults. Also use to verify upstream service reachability.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":   {"type": "string"},
                    "pod_name":    {"type": "string", "description": "Source pod name"},
                    "target_host": {"type": "string", "description": "Target hostname or IP e.g. 'redis-cart'"},
                    "target_port": {"type": "integer", "description": "Target TCP port"},
                },
                "required": ["namespace", "pod_name", "target_host", "target_port"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "check_dns_resolution",
            "description": "Test DNS resolution for a hostname from inside a pod. Use to diagnose dns_failure and dns_random_response faults. Shows resolved IP and nameserver config.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace": {"type": "string"},
                    "pod_name":  {"type": "string"},
                    "hostname":  {"type": "string", "description": "Hostname to resolve e.g. 'cartservice', 'redis-cart.staging.svc.cluster.local'"},
                },
                "required": ["namespace", "pod_name", "hostname"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "check_http_endpoint",
            "description": "Make an HTTP request from inside a pod and return status code, headers, and latency. Use to detect http_abort, http_error_500/503, http_delay, http_header_corrupt faults.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace": {"type": "string"},
                    "pod_name":  {"type": "string"},
                    "path":      {"type": "string", "description": "HTTP path e.g. '/_healthz', '/api/v1/products'", "default": "/"},
                    "port":      {"type": "integer", "description": "HTTP port", "default": 8080},
                },
                "required": ["namespace", "pod_name"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_pod_time",
            "description": "Get the current system time inside a pod and compare against UTC host time. Use to detect clock_skew faults (TimeChaos). A difference > 30s indicates skew.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace": {"type": "string"},
                    "pod_name":  {"type": "string"},
                },
                "required": ["namespace", "pod_name"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_resource_quotas",
            "description": "List ResourceQuota objects and current usage vs limits. Use to diagnose resource_quota_exceeded when pods are Pending due to quota exhaustion. Fields marked AT LIMIT are the constraint.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace": {"type": "string"},
                },
                "required": ["namespace"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_hpa_status",
            "description": "Return HPA config and scaling state for a deployment. Use to diagnose hpa_max_capacity when the HPA is capped and cannot scale out under load.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":  {"type": "string"},
                    "deployment": {"type": "string"},
                },
                "required": ["namespace", "deployment"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "list_secrets",
            "description": "List secrets referenced by a deployment (volumes + env) and whether each exists. Use to diagnose missing_secret faults — MISSING secrets cause pods to fail at startup.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace": {"type": "string"},
                    "service":   {"type": "string"},
                },
                "required": ["namespace", "service"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "list_configmaps",
            "description": "List ConfigMaps referenced by a deployment and whether each exists. Use to diagnose missing_configmap faults.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace": {"type": "string"},
                    "service":   {"type": "string"},
                },
                "required": ["namespace", "service"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "list_chaos_objects",
            "description": (
                "List all active Chaos Mesh fault injections in the namespace "
                "(StressChaos, NetworkChaos, TimeChaos, HTTPChaos, DNSChaos, PodChaos). "
                "Use when a service appears healthy from K8s but is experiencing CPU stress, "
                "network partition/latency/loss/bandwidth, clock skew, HTTP errors, DNS failures, "
                "or pod kills that are invisible to normal K8s tooling. "
                "If objects are found, use delete_chaos_object to remove them."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace": {"type": "string"},
                },
                "required": ["namespace"],
            },
        },
    },
    # ── NEW WRITE TOOLS ───────────────────────────────────────────────────────
    {
        "type": "function",
        "function": {
            "name": "delete_chaos_object",
            "description": (
                "Delete an active Chaos Mesh fault injection to immediately restore normal "
                "cluster behaviour. Use only after list_chaos_objects confirms an active chaos "
                "object is causing the fault. kind must be one of: StressChaos, NetworkChaos, "
                "TimeChaos, HTTPChaos, DNSChaos, PodChaos. "
                "Removing the object stops the injection — pods recover within ~30s."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":  {"type": "string"},
                    "kind":       {"type": "string", "description": "e.g. StressChaos, NetworkChaos, TimeChaos, HTTPChaos, DNSChaos, PodChaos"},
                    "name":       {"type": "string", "description": "Exact chaos object name from list_chaos_objects. Parameter is 'name', NOT 'policy_name'."},
                    "confidence": {"type": "number", "description": "Your confidence 0.0-1.0."},
                },
                "required": ["namespace", "kind", "name", "confidence"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "uncordon_node",
            "description": "Uncordon the node running this service's pods so scheduling resumes. Use when get_node_status or get_k8s_events shows a node was cordoned (node_not_ready fault).",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":  {"type": "string"},
                    "service":    {"type": "string"},
                    "confidence": {"type": "number", "description": "Your confidence 0.0-1.0."},
                },
                "required": ["namespace", "service", "confidence"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "delete_network_policy",
            "description": "Delete a NetworkPolicy blocking traffic. Use only after get_network_policies confirms a deny-all or fault-injected policy is the cause.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":   {"type": "string"},
                    "policy_name": {"type": "string", "description": "Exact name of the NetworkPolicy to delete"},
                    "confidence":  {"type": "number", "description": "Your confidence 0.0-1.0."},
                },
                "required": ["namespace", "policy_name", "confidence"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "patch_resource_quota",
            "description": "Increase ResourceQuota limits when pods cannot schedule due to quota exhaustion. Use after get_resource_quotas shows a resource is AT LIMIT.",
            "parameters": {
                "type": "object",
                "properties": {
                    "namespace":     {"type": "string"},
                    "quota_name":    {"type": "string", "description": "Name of the ResourceQuota object"},
                    "cpu_limit":     {"type": "string", "description": "New CPU limit e.g. '4', '2000m'"},
                    "memory_limit":  {"type": "string", "description": "New memory limit e.g. '4Gi', '2048Mi'"},
                    "pod_limit":     {"type": "integer", "description": "New max pods count"},
                    "confidence":    {"type": "number", "description": "Your confidence 0.0-1.0."},
                },
                "required": ["namespace", "quota_name", "confidence"],
            },
        },
    },
]


# ── Agent ─────────────────────────────────────────────────────────────────────

class LLMAgent:
    def __init__(self):
        self.client = OpenAI(api_key=settings.openai_api_key)
        self._risk_scorer = RiskScorer()
        self._policy = self._load_policy()

    def _load_policy(self) -> dict:
        try:
            with open("config/policy_rules.yaml") as f:
                return yaml.safe_load(f)["policy"]
        except Exception:
            return {"namespace_whitelist": ["staging", "default", "production"],
                    "freeze_windows": [], "scaling_limits": {"max_replicas": 20}}

    def _policy_check(self, tool_name: str, tool_args: dict) -> dict:
        """Sync policy gate — namespace whitelist, freeze windows, scaling limits."""
        namespace = tool_args.get("namespace", "")

        if namespace not in self._policy.get("namespace_whitelist", []):
            return {"allowed": False,
                    "reason": f"Namespace '{namespace}' not in whitelist"}

        now = datetime.now(timezone.utc)
        for window in self._policy.get("freeze_windows", []):
            start = datetime.fromisoformat(window["start"].replace("Z", "+00:00"))
            end   = datetime.fromisoformat(window["end"].replace("Z", "+00:00"))
            if start <= now <= end:
                return {"allowed": False,
                        "reason": f"Freeze window active: {window.get('reason', 'scheduled freeze')}"}

        if tool_name == "scale_up":
            max_r = self._policy.get("scaling_limits", {}).get("max_replicas", 20)
            if tool_args.get("replicas", 1) > max_r:
                return {"allowed": False,
                        "reason": f"Replicas {tool_args['replicas']} exceeds max {max_r}"}

        return {"allowed": True, "reason": "Policy checks passed"}

    def _safety_check(self, tool_name: str, tool_args: dict) -> tuple[bool, str]:
        """Run policy + risk scorer before executing any write tool.

        Returns (proceed: bool, message: str)
        The confidence is extracted from tool_args and consumed here.
        """
        confidence = float(tool_args.pop("confidence", 1.0))

        # Policy gate
        policy_result = self._policy_check(tool_name, tool_args)
        if not policy_result["allowed"]:
            return False, f"POLICY BLOCKED: {policy_result['reason']}. Use collect_diagnostics."

        # Risk score
        service = tool_args.get("deployment") or tool_args.get("service", "unknown")
        namespace = tool_args.get("namespace", "default")
        risk = self._risk_scorer.score(
            classifier_confidence=confidence,
            remediation_confidence=confidence,
            action_risk_value=ACTION_RISK_VALUES.get(tool_name, 0.5),
            affected_service=service,
            namespace=namespace,
            action_type=tool_name,
        )
        tier      = risk["tier"]
        tier_name = risk["tier_name"]
        score     = risk["risk_score"]

        if tier == 3:
            return False, (
                f"HUMAN_APPROVAL required (risk={score:.2f}, confidence={confidence:.0%}). "
                f"Evidence insufficient for autonomous action. Use collect_diagnostics."
            )

        notify = " [Notification will be sent]" if tier == 2 else ""
        return True, f"Approved: {tier_name} (risk={score:.2f}){notify}"

    def investigate(
        self,
        service: str,
        namespace: str,
        alert_context: Optional[dict] = None,
        verbose: bool = True,
        _retry_count: int = 0,
        stream_callback=None,   # callable(dict) — called after each tool call for UI streaming
    ) -> dict:
        """
        Run an agentic investigation loop for the given service alert.
        On 'failed' outcome automatically retries once with previous attempt context.
        """
        ctx = dict(alert_context or {})
        ctx["_retry_count"] = _retry_count

        # Stable identifiers for this investigation (preserved across retries)
        if _retry_count == 0:
            ctx["_incident_id"] = _uuid.uuid4().hex
            ctx["_t_start"]     = time.time()
        incident_id = ctx["_incident_id"]
        t_start     = ctx["_t_start"]

        alert_msg = self._build_alert_message(service, namespace, ctx)
        messages = [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user",   "content": alert_msg},
        ]

        if verbose:
            retry_tag = f" [retry #{_retry_count}]" if _retry_count else ""
            print(f"\n  Alert sent: {alert_msg.splitlines()[0]}{retry_tag}")

        tool_calls_made = 0
        key_findings: list[str] = []   # one-line summaries of important read-tool findings

        for _ in range(MAX_ITERATIONS):
            response = self.client.chat.completions.create(
                model=MODEL,
                messages=messages,
                tools=TOOLS,
                tool_choice="auto",
            )
            msg = response.choices[0].message
            finish_reason = response.choices[0].finish_reason

            msg_dict: dict = {"role": "assistant", "content": msg.content or ""}
            if msg.tool_calls:
                msg_dict["tool_calls"] = [
                    {"id": tc.id, "type": "function",
                     "function": {"name": tc.function.name,
                                  "arguments": tc.function.arguments}}
                    for tc in msg.tool_calls
                ]
            messages.append(msg_dict)

            if finish_reason == "stop" or not msg.tool_calls:
                result = self._parse_final_response(msg.content or "")
                result["tool_calls_made"] = tool_calls_made
                result["retry_count"] = _retry_count

                # Auto-retry once on failed outcome
                if result["outcome"] == "failed" and _retry_count < 1:
                    if verbose:
                        print(f"\n  Outcome FAILED — retrying with previous attempt context...")
                    retry_ctx = {
                        **ctx,
                        "previous_attempt": {
                            "fault_type":   result["fault_type"],
                            "action_taken": result["action_taken"],
                            "reasoning":    result["reasoning"],
                            "key_findings": key_findings[-8:],
                        },
                    }
                    return self.investigate(
                        service, namespace, retry_ctx, verbose, _retry_count=1
                    )

                # Record to incident memory so future runs have prior context
                try:
                    IncidentMemory().record(
                        service=service,
                        fault_type=result["fault_type"],
                        action_taken=result.get("action_taken", "none"),
                        outcome=result["outcome"],
                    )
                except Exception:
                    pass

                result["incident_id"] = incident_id
                self._record_outcome(incident_id, result, service, namespace, t_start)
                return result

            for tc in msg.tool_calls:
                tool_name = tc.function.name
                try:
                    tool_args = json.loads(tc.function.arguments)
                except json.JSONDecodeError:
                    tool_args = {}

                tool_calls_made += 1
                if verbose:
                    # Show confidence separately, keep args readable
                    display_args = {k: v for k, v in tool_args.items() if k != "confidence"}
                    conf = tool_args.get("confidence")
                    conf_str = f" [conf={conf:.0%}]" if conf is not None else ""
                    args_str = ", ".join(f"{k}={v!r}" for k, v in display_args.items())
                    print(f"  [{tool_calls_made}] {tool_name}({args_str}){conf_str}")

                tool_result = self._execute_tool(tool_name, tool_args)

                # Capture first meaningful line of read-tool results for retry context
                if tool_name in agent_tools.READ_TOOLS:
                    first_line = next(
                        (ln.strip() for ln in tool_result.splitlines() if ln.strip()),
                        ""
                    )
                    if first_line:
                        key_findings.append(f"{tool_name}: {first_line[:120]}")

                if verbose:
                    lines = tool_result.splitlines()
                    for line in lines[:4]:
                        print(f"       {line}".encode(
                            sys.stdout.encoding or "utf-8", errors="replace"
                        ).decode(sys.stdout.encoding or "utf-8", errors="replace"))
                    if len(lines) > 4:
                        print(f"       ... (+{len(lines)-4} more lines)")

                # Strip control characters that cause JSON encoding failures
                # (Chaos Mesh pod-failure can leave null bytes / binary in status fields)
                safe_result = "".join(
                    ch for ch in tool_result if ch >= " " or ch in "\n\r\t"
                )

                if stream_callback is not None:
                    stream_callback({
                        "index":     tool_calls_made,
                        "name":      tool_name,
                        "args":      {k: v for k, v in tool_args.items() if k != "confidence"},
                        "conf":      tool_args.get("confidence"),
                        "result":    safe_result,
                        "is_write":  tool_name in agent_tools.WRITE_TOOLS,
                    })

                messages.append({
                    "role": "tool",
                    "tool_call_id": tc.id,
                    "content": safe_result,
                })

        logger.warning(f"Max iterations reached for {service}/{namespace}")
        result = {
            "fault_type": "unknown",
            "root_cause": "Investigation exceeded max tool calls.",
            "action_taken": "none",
            "outcome": "escalate",
            "confidence": 0.0,
            "reasoning": "Too many iterations — needs human review.",
            "tool_calls_made": tool_calls_made,
            "retry_count": _retry_count,
        }
        try:
            IncidentMemory().record(service, "unknown", "none", "escalate")
        except Exception:
            pass
        result["incident_id"] = incident_id
        self._record_outcome(incident_id, result, service, namespace, t_start)
        return result

    def _record_outcome(
        self,
        incident_id: str,
        result: dict,
        service: str,
        namespace: str,
        t_start: float,
    ) -> None:
        """Persist outcome to LearningStore + ExplainabilityGenerator (both async, called sync).
        Silently ignored on any failure so the main pipeline is never blocked."""

        async def _persist() -> None:
            mttr = round(time.time() - t_start, 1)
            start_iso = datetime.fromtimestamp(t_start, tz=timezone.utc).isoformat()
            now_iso   = datetime.now(timezone.utc).isoformat()

            # ── LearningStore ──────────────────────────────────────────────────
            from src.learning.store import LearningStore
            await LearningStore().record(
                incident_id=incident_id,
                incident_type=result.get("fault_type", "unknown"),
                root_cause=result.get("fault_type", "unknown"),
                action_type=result.get("action_taken", "none"),
                affected_service=service,
                namespace=namespace,
                classifier_confidence=result.get("confidence", 0.0),
                diagnosis_confidence=result.get("confidence", 0.0),
                risk_score=0.0,
                risk_tier=1,
                outcome=result.get("outcome", "escalate"),
                resolution_time_seconds=mttr,
                details=result,
            )

            # ── ExplainabilityGenerator ────────────────────────────────────────
            from src.explainability.generator import ExplainabilityGenerator
            await ExplainabilityGenerator().generate(
                incident_id=incident_id,
                incident_data={
                    "trigger_type":      result.get("fault_type", "unknown"),
                    "affected_service":  service,
                    "namespace":         namespace,
                    "severity":          "high",
                    "event_types":       [],
                    "detected_at":       start_iso,
                },
                classification={
                    "fault_type":       result.get("fault_type", "unknown"),
                    "fault_confidence": result.get("confidence", 0.0),
                },
                diagnosis={
                    "root_cause": result.get("root_cause", ""),
                    "severity":   "high",
                    "reasoning":  result.get("reasoning", ""),
                },
                decision={
                    "risk": {
                        "risk_score": 0.0, "tier": 1,
                        "tier_name": "AUTO_EXECUTE", "factor_breakdown": {},
                    },
                    "selection": {
                        "action": {
                            "type":               result.get("action_taken", "none"),
                            "target_deployment":  service,
                            "parameters":         {},
                        },
                        "reasoning":  result.get("reasoning", ""),
                        "fault_type": result.get("fault_type", "unknown"),
                    },
                    "policy_result": {"allowed": True, "reason": "agent-executed"},
                },
                execution_result={
                    "outcome":       result.get("outcome", "escalate"),
                    "action_result": {"message": result.get("action_taken", "none")},
                    "verification":  {
                        "state":         result.get("outcome"),
                        "passed_checks": 1,
                        "total_checks":  1,
                    },
                    "rollback":      None,
                    "started_at":    start_iso,
                    "completed_at":  now_iso,
                },
            )

        def _run() -> None:
            asyncio.run(_persist())

        try:
            asyncio.run(_persist())
        except RuntimeError:
            # Event loop already running (Streamlit) — offload to a thread
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                try:
                    pool.submit(_run).result(timeout=10)
                except Exception:
                    pass
        except Exception:
            pass

    def _execute_tool(self, name: str, args: dict) -> str:
        """Execute a tool. Write tools go through policy + risk check first."""
        tool_fn = agent_tools.ALL_TOOLS.get(name)
        if tool_fn is None:
            return f"Unknown tool: {name}"

        # Safety gate for all write tools except collect_diagnostics
        if name in agent_tools.WRITE_TOOLS and name != "collect_diagnostics":
            proceed, safety_msg = self._safety_check(name, args)
            if not proceed:
                logger.warning(f"Write tool {name} blocked: {safety_msg}")
                return safety_msg   # LLM sees why it was blocked and can try collect_diagnostics

        try:
            return tool_fn(**args)
        except TypeError as e:
            return f"Tool call error ({name}): {e}"
        except Exception as e:
            logger.error(f"Tool {name} failed: {e}")
            return f"Tool {name} failed: {e}"

    def _build_alert_message(self, service: str, namespace: str, ctx: dict) -> str:
        lines = [f"ALERT: {service} in namespace {namespace} requires investigation."]

        # Manual trigger signals from watcher/test-suite
        for key, label in [("terminated_reason", "Terminated reason"),
                            ("restart_count",     "Restart count"),
                            ("waiting_reason",    "Waiting reason"),
                            ("memory_limit",      "Current memory limit")]:
            if ctx.get(key):
                lines.append(f"{label}: {ctx[key]}")
        if ctx.get("extra"):
            lines.append(ctx["extra"])

        # ── Pre-fetched K8s context (saves 3-4 tool calls) ────────────────────
        try:
            pod_status = agent_tools.get_pod_status(namespace, service)
            if "Error" not in pod_status:
                lines.append(f"\n## Pod state")
                lines.extend(pod_status.splitlines()[:8])
        except Exception:
            pass

        try:
            events = agent_tools.get_k8s_events(namespace, service, limit=5)
            if "No events" not in events and "Error" not in events:
                lines.append(f"\n## Recent K8s events")
                lines.extend(events.splitlines()[:8])
        except Exception:
            pass

        try:
            config = agent_tools.get_resource_config(namespace, service)
            if "Error" not in config:
                lines.append(f"\n## Resource config")
                lines.extend(config.splitlines()[:10])
        except Exception:
            pass

        # ── Cross-service correlation ──────────────────────────────────────────
        try:
            all_pods = agent_tools.list_pods_in_namespace(namespace)
            degraded = [
                ln for ln in all_pods.splitlines()
                if ("ready=False" in ln or "CrashLoop" in ln or "Error" in ln
                    or "Pending" in ln or "OOMKilled" in ln)
                and service not in ln
            ]
            if degraded:
                lines.append(f"\n## Other degraded services in {namespace} (possible cascade)")
                lines.extend(degraded[:5])
        except Exception:
            pass

        # ── Prior incident memory ──────────────────────────────────────────────
        try:
            prior = IncidentMemory().get_prior(service)
            if prior:
                lines.append(f"\n## Prior incident history")
                lines.append(prior)
        except Exception:
            pass

        # ── Retry context ──────────────────────────────────────────────────────
        prev = ctx.get("previous_attempt")
        if prev:
            lines.append(f"\n## Previous attempt FAILED — try a different approach")
            lines.append(f"  Identified as: {prev.get('fault_type', '?')}")
            lines.append(f"  Tried: {prev.get('action_taken', '?')}")
            lines.append(f"  Why it failed: {prev.get('reasoning', '?')[:200]}")
            findings = prev.get("key_findings", [])
            if findings:
                lines.append("  Key findings already collected (do not re-fetch):")
                for f in findings:
                    lines.append(f"    - {f}")

        lines.append("\nInvestigate, identify root cause, and remediate.")
        return "\n".join(lines)

    def _parse_final_response(self, content: str) -> dict:
        """Parse the LLM's final JSON response."""
        fallback = {
            "fault_type": "unknown",
            "root_cause": content[:200] if content else "No response",
            "action_taken": "none",
            "outcome": "escalate",
            "confidence": 0.0,
            "reasoning": content[:300] if content else "",
        }
        if not content:
            return fallback

        clean = content.strip()
        # Strip markdown code fences
        if clean.startswith("```"):
            lines = clean.splitlines()
            clean = "\n".join(lines[1:])
        if clean.endswith("```"):
            lines = clean.splitlines()
            clean = "\n".join(lines[:-1])
        clean = clean.strip()

        try:
            parsed = json.loads(clean)
            for key in ("fault_type", "root_cause", "action_taken",
                        "outcome", "confidence", "reasoning"):
                if key not in parsed:
                    parsed[key] = fallback[key]
            return parsed
        except json.JSONDecodeError:
            fallback["root_cause"] = content[:300]
            return fallback
