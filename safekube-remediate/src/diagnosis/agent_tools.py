"""
SafeKube Agent Tools — callable functions for the agentic LLM loop.

Tool categories:
  READ-ONLY  — always execute immediately (safe, no cluster changes)
  WRITE      — modify the cluster (increase_memory, restart, etc.)

All tools return a plain-text string the LLM can directly read.
"""

from __future__ import annotations
import re, json
from datetime import datetime, timezone, timedelta
from typing import Optional

import requests
from kubernetes import client as k8s_client

from src.common.config import settings

# ── Helpers ───────────────────────────────────────────────────────────────────

def _v1() -> k8s_client.CoreV1Api:
    return k8s_client.CoreV1Api()

def _apps() -> k8s_client.AppsV1Api:
    return k8s_client.AppsV1Api()

def _fmt_mem(bytes_val: Optional[int]) -> str:
    if bytes_val is None:
        return "?"
    mib = bytes_val / (1024 * 1024)
    return f"{mib:.0f}MiB"

def _parse_k8s_quantity(q: str) -> int:
    """Convert K8s memory quantity string to bytes."""
    q = q.strip()
    multipliers = {"Ki": 1024, "Mi": 1024**2, "Gi": 1024**3,
                   "Ti": 1024**4, "k": 1000, "M": 1000**2, "G": 1000**3}
    for suffix, mult in multipliers.items():
        if q.endswith(suffix):
            return int(float(q[:-len(suffix)]) * mult)
    return int(q)

def _prometheus_query(promql: str, step: str = "15s") -> list[dict]:
    """Run an instant Prometheus query. Returns list of {metric, value}."""
    try:
        r = requests.get(
            f"{settings.prometheus_url}/api/v1/query",
            params={"query": promql},
            timeout=8,
        )
        data = r.json()
        if data.get("status") == "success":
            return data["data"]["result"]
        return []
    except Exception:
        return []

def _prometheus_range(promql: str, window_minutes: int = 5) -> list[dict]:
    """Run a range Prometheus query over the last N minutes."""
    try:
        end = datetime.now(timezone.utc)
        start = end - timedelta(minutes=window_minutes)
        r = requests.get(
            f"{settings.prometheus_url}/api/v1/query_range",
            params={
                "query": promql,
                "start": start.timestamp(),
                "end": end.timestamp(),
                "step": "15s",
            },
            timeout=8,
        )
        data = r.json()
        if data.get("status") == "success":
            return data["data"]["result"]
        return []
    except Exception:
        return []

def _parse_oom_event_message(msg: str) -> Optional[dict]:
    """Extract memory stats from kubelet OOMKilling event message body."""
    result = {}
    # Pattern: "anon-rss:480000kB"
    for key in ("total-vm", "anon-rss", "file-rss", "shmem-rss"):
        m = re.search(rf"{key}:(\d+)kB", msg)
        if m:
            result[key] = int(m.group(1)) * 1024  # bytes
    # Pattern: "limit 10485760 bytes"
    m = re.search(r"limit (\d+) bytes", msg)
    if m:
        result["limit-bytes"] = int(m.group(1))
    return result if result else None


# ── READ-ONLY TOOLS ───────────────────────────────────────────────────────────

def get_pod_status(namespace: str, service: str) -> str:
    """Return current status of all pods for a service."""
    try:
        pods = _v1().list_namespaced_pod(namespace, label_selector=f"app={service}")
    except Exception as e:
        return f"Error fetching pods: {e}"

    if not pods.items:
        return f"No pods found for service '{service}' in namespace '{namespace}'."

    lines = [f"Pod status for {service} in {namespace}:"]
    for pod in pods.items:
        phase = pod.status.phase or "Unknown"
        ready = any(
            c.type == "Ready" and c.status == "True"
            for c in (pod.status.conditions or [])
        )
        restarts = 0
        terminated_reason = None
        waiting_reason = None
        for cs in (pod.status.container_statuses or []):
            restarts = max(restarts, cs.restart_count or 0)
            if cs.last_state and cs.last_state.terminated:
                terminated_reason = cs.last_state.terminated.reason
            if cs.state and cs.state.waiting:
                waiting_reason = cs.state.waiting.reason
        line = (f"  pod_name={pod.metadata.name}  phase={phase} ready={ready} "
                f"restarts={restarts}")
        if waiting_reason:
            line += f" waiting={waiting_reason}"
        if terminated_reason:
            line += f" last_terminated={terminated_reason}"
        lines.append(line)
    return "\n".join(lines)


def get_pod_logs(namespace: str, pod_name: str,
                 previous: bool = False, tail: int = 80,
                 container: str = "") -> str:
    """Return recent log lines from a pod container.

    Set previous=true to get logs from the last terminated container
    (critical for crash-looping pods that die before scraping).
    Set container to an init container name to fetch init container logs
    (e.g. when pod is stuck in Init:CrashLoopBackOff or PodInitializing).
    """
    try:
        kwargs = dict(previous=previous, tail_lines=tail)
        if container:
            kwargs["container"] = container
        logs = _v1().read_namespaced_pod_log(pod_name, namespace, **kwargs)
        if not logs.strip():
            return f"No logs available for {pod_name} container={container or 'default'} (previous={previous})."
        label = f"container={container}" if container else f"previous={previous}"
        return f"Logs for {pod_name} ({label}, last {tail} lines):\n{logs}"
    except Exception as e:
        return f"Could not fetch logs for {pod_name}: {e}"


def get_k8s_events(namespace: str, service: str, limit: int = 20) -> str:
    """Return recent K8s events for a service, including OOMKilling message bodies.

    OOMKilling events contain exact RSS memory at time of kill — use this
    to get real memory numbers when Prometheus shows zeros.
    """
    try:
        events = _v1().list_namespaced_event(
            namespace,
            field_selector=f"involvedObject.name={service}",
        )
    except Exception:
        # Fall back to label-based search
        try:
            events = _v1().list_namespaced_event(namespace)
        except Exception as e:
            return f"Error fetching events: {e}"

    relevant = [
        e for e in events.items
        if service in (e.involved_object.name or "")
    ]
    relevant.sort(key=lambda e: e.last_timestamp or datetime.min.replace(tzinfo=timezone.utc),
                  reverse=True)
    relevant = relevant[:limit]

    if not relevant:
        return f"No events found for {service} in {namespace}."

    lines = [f"K8s events for {service} (most recent first):"]
    for e in relevant:
        ts = e.last_timestamp.strftime("%H:%M:%S") if e.last_timestamp else "?"
        count = e.count or 1
        msg = (e.message or "").replace("\n", " ")[:200]
        line = f"  [{ts}] {e.reason} (x{count}): {msg}"
        lines.append(line)

        # Parse OOMKilling event bodies — contains RSS at kill time
        if e.reason in ("OOMKilling", "OOMKilled"):
            parsed = _parse_oom_event_message(e.message or "")
            if parsed:
                anon_rss_mib = parsed.get("anon-rss", 0) / (1024 * 1024)
                total_vm_mib = parsed.get("total-vm", 0) / (1024 * 1024)
                limit_mib = parsed.get("limit-bytes", 0) / (1024 * 1024)
                lines.append(
                    f"    -> OOM detail: RSS={anon_rss_mib:.0f}MiB "
                    f"total-vm={total_vm_mib:.0f}MiB"
                    + (f" limit={limit_mib:.0f}MiB" if limit_mib else "")
                )

    return "\n".join(lines)


def query_loki(logql: str, window_minutes: int = 5, limit: int = 50) -> str:
    """Run a LogQL query against Loki and return matching log lines.

    Use for querying historical application logs across services — especially
    useful for network faults, connection errors, retries, and timeouts that
    don't appear in K8s events or pod status.

    Examples:
      logql='{app="cartservice"} |= "connection refused"'
      logql='{app="frontend"} | json | status >= 500'
      logql='{namespace="staging"} |= "timeout" | rate[5m]'
    """
    try:
        end = datetime.now(timezone.utc)
        start = end - timedelta(minutes=window_minutes)
        r = requests.get(
            f"{settings.loki_url}/loki/api/v1/query_range",
            params={
                "query": logql,
                "start": str(int(start.timestamp() * 1e9)),  # nanoseconds
                "end":   str(int(end.timestamp() * 1e9)),
                "limit": limit,
                "direction": "backward",
            },
            timeout=10,
        )
        data = r.json()
        if data.get("status") != "success":
            return f"Loki query failed: {data.get('error', 'unknown error')}"

        streams = data.get("data", {}).get("result", [])
        if not streams:
            return f"No log entries found for: {logql} (last {window_minutes}min)"

        lines = [f"Loki query ({window_minutes}min): {logql}"]
        total = 0
        for stream in streams:
            labels = stream.get("stream", {})
            app = labels.get("app", labels.get("container", "?"))
            for ts_ns, msg in stream.get("values", []):
                ts = datetime.fromtimestamp(int(ts_ns) / 1e9, tz=timezone.utc)
                lines.append(f"  [{ts.strftime('%H:%M:%S')}] {app}: {msg[:200]}")
                total += 1
                if total >= limit:
                    break
            if total >= limit:
                break

        lines.append(f"  ({total} entries shown, window={window_minutes}min)")
        return "\n".join(lines)
    except Exception as e:
        return f"Loki query error: {e}"


def query_prometheus(promql: str, window_minutes: int = 5) -> str:
    """Run a PromQL query and return formatted results.

    For instant queries use window_minutes=0.
    For range queries (trends), specify window_minutes > 0.

    Examples:
      promql="container_memory_working_set_bytes{pod='cartservice-xxx'}"
      promql="rate(container_cpu_usage_seconds_total[5m])"
      promql="kube_pod_container_status_restarts_total{namespace='staging'}"
    """
    if window_minutes > 0:
        results = _prometheus_range(promql, window_minutes)
        if not results:
            return f"No data for: {promql}"
        lines = [f"Prometheus range query ({window_minutes}min): {promql}"]
        for r in results[:5]:
            labels = {k: v for k, v in r["metric"].items()
                      if k not in ("__name__", "job", "instance")}
            values = r.get("values", [])
            if values:
                recent = [float(v[1]) for v in values[-5:] if v[1] != "NaN"]
                if recent:
                    lines.append(
                        f"  {labels}: mean={sum(recent)/len(recent):.2f} "
                        f"last={recent[-1]:.2f}"
                    )
        return "\n".join(lines) if len(lines) > 1 else f"No values for: {promql}"
    else:
        results = _prometheus_query(promql)
        if not results:
            return f"No data for: {promql}"
        lines = [f"Prometheus instant query: {promql}"]
        for r in results[:10]:
            labels = {k: v for k, v in r["metric"].items()
                      if k not in ("__name__", "job", "instance")}
            val = r.get("value", [None, "?"])[1]
            lines.append(f"  {labels}: {val}")
        return "\n".join(lines)


def get_resource_config(namespace: str, deployment: str) -> str:
    """Return resource limits, requests, replicas, and image for a deployment."""
    try:
        dep = _apps().read_namespaced_deployment(deployment, namespace)
    except Exception as e:
        return f"Deployment '{deployment}' not found in '{namespace}': {e}"

    spec = dep.spec
    containers = spec.template.spec.containers or []
    lines = [f"Resource config for {deployment} in {namespace}:"]
    lines.append(f"  Replicas: desired={spec.replicas} "
                 f"ready={dep.status.ready_replicas or 0} "
                 f"available={dep.status.available_replicas or 0}")

    for c in containers:
        lines.append(f"  Container: {c.name}")
        lines.append(f"    Image: {c.image}")
        res = c.resources
        if res:
            lim = res.limits or {}
            req = res.requests or {}
            lines.append(f"    Limits:   cpu={lim.get('cpu','?')} memory={lim.get('memory','?')}")
            lines.append(f"    Requests: cpu={req.get('cpu','?')} memory={req.get('memory','?')}")
        # Env vars (redact secret refs)
        if c.env:
            for ev in c.env[:10]:
                if ev.value_from and ev.value_from.secret_key_ref:
                    lines.append(f"    Env: {ev.name}=<from-secret:{ev.value_from.secret_key_ref.name}>")
                elif ev.value:
                    lines.append(f"    Env: {ev.name}={ev.value[:60]}")
        # Probe config — critical for diagnosing readiness/liveness failures
        # kubernetes Python client ≥v28 uses exec_action; older versions use exec
        for probe_attr, label in [("readiness_probe", "ReadinessProbe"),
                                   ("liveness_probe",  "LivenessProbe ")]:
            probe = getattr(c, probe_attr, None)
            if probe is None:
                continue
            if probe.http_get:
                lines.append(f"    {label}: GET {probe.http_get.path}:{probe.http_get.port} "
                             f"initialDelay={probe.initial_delay_seconds}s "
                             f"period={probe.period_seconds}s "
                             f"failureThreshold={probe.failure_threshold}")
            elif probe.tcp_socket:
                lines.append(f"    {label}: tcp_socket port={probe.tcp_socket.port}")
            else:
                exec_action = (getattr(probe, "exec_action", None)
                               or getattr(probe, "exec", None))
                if exec_action:
                    lines.append(f"    {label}: exec={exec_action.command}")

    # Init containers — critical for diagnosing Init:CrashLoopBackOff / PodInitializing
    init_containers = spec.template.spec.init_containers or []
    if init_containers:
        lines.append(f"  InitContainers ({len(init_containers)}):")
        for ic in init_containers:
            lines.append(f"    - {ic.name}: image={ic.image} command={ic.command}")

    return "\n".join(lines)


def get_service_endpoints(namespace: str, service: str) -> str:
    """Return service selector, endpoints, and ports. Useful for connection refused faults."""
    lines = []
    try:
        svc = _v1().read_namespaced_service(service, namespace)
        selector = svc.spec.selector or {}
        ports = [(p.port, p.target_port, p.protocol)
                 for p in (svc.spec.ports or [])]
        lines.append(f"Service {service} in {namespace}:")
        lines.append(f"  Type: {svc.spec.type}")
        lines.append(f"  Selector: {selector}")
        lines.append(f"  Ports: {ports}")
        lines.append(f"  ClusterIP: {svc.spec.cluster_ip}")
    except Exception as e:
        lines.append(f"Service '{service}' not found: {e}")

    try:
        ep = _v1().read_namespaced_endpoints(service, namespace)
        subsets = ep.subsets or []
        if subsets:
            for sub in subsets:
                addrs = [a.ip for a in (sub.addresses or [])]
                not_ready = [a.ip for a in (sub.not_ready_addresses or [])]
                lines.append(f"  Ready endpoints: {addrs}")
                if not_ready:
                    lines.append(f"  Not-ready endpoints: {not_ready}")
        else:
            lines.append("  Endpoints: NONE (service has no ready backends)")
    except Exception:
        pass

    return "\n".join(lines) if lines else f"No info for service {service}"


def get_node_status(namespace: str, service: str) -> str:
    """Return node conditions (pressure, disk, memory) for nodes running this service."""
    try:
        pods = _v1().list_namespaced_pod(namespace, label_selector=f"app={service}")
        node_names = list({p.spec.node_name for p in pods.items if p.spec.node_name})
    except Exception as e:
        return f"Error: {e}"

    if not node_names:
        return "No nodes found for this service."

    lines = []
    for node_name in node_names[:3]:
        try:
            node = _v1().read_node(node_name)
            conditions = {c.type: c.status for c in (node.status.conditions or [])}
            alloc = node.status.allocatable or {}
            lines.append(f"Node: {node_name}")
            lines.append(f"  Unschedulable: {node.spec.unschedulable or False}")
            lines.append(f"  MemoryPressure: {conditions.get('MemoryPressure','?')}")
            lines.append(f"  DiskPressure: {conditions.get('DiskPressure','?')}")
            lines.append(f"  CPUPressure: {conditions.get('PIDPressure','?')}")
            lines.append(f"  Ready: {conditions.get('Ready','?')}")
            lines.append(f"  Allocatable: cpu={alloc.get('cpu','?')} "
                         f"memory={alloc.get('memory','?')}")
        except Exception as e:
            lines.append(f"Node {node_name}: {e}")
    return "\n".join(lines)


def list_pods_in_namespace(namespace: str) -> str:
    """List all pods in the namespace with their status. Useful for cascade detection."""
    try:
        pods = _v1().list_namespaced_pod(namespace)
    except Exception as e:
        return f"Error: {e}"

    lines = [f"All pods in {namespace}:"]
    for pod in pods.items:
        phase = pod.status.phase or "Unknown"
        restarts = max(
            (cs.restart_count or 0) for cs in (pod.status.container_statuses or [])
        ) if pod.status.container_statuses else 0
        ready = any(
            c.type == "Ready" and c.status == "True"
            for c in (pod.status.conditions or [])
        )
        lines.append(f"  {pod.metadata.name}: {phase} ready={ready} restarts={restarts}")
    return "\n".join(lines)


# ── WRITE TOOLS ───────────────────────────────────────────────────────────────

def increase_memory(namespace: str, deployment: str, new_limit: str,
                    new_request: Optional[str] = None) -> str:
    """Increase memory limit (and optionally request) for a deployment.

    new_limit: K8s memory quantity string e.g. '256Mi', '1Gi'
    new_request: optional, defaults to 50% of new_limit if not specified
    """
    try:
        apps = _apps()
        dep = apps.read_namespaced_deployment(deployment, namespace)
        containers = dep.spec.template.spec.containers or []
        if not containers:
            return f"No containers found in deployment {deployment}"

        container = containers[0]
        old_limit = (container.resources.limits or {}).get("memory", "?")

        if container.resources is None:
            container.resources = k8s_client.V1ResourceRequirements()
        if container.resources.limits is None:
            container.resources.limits = {}
        if container.resources.requests is None:
            container.resources.requests = {}

        container.resources.limits["memory"] = new_limit
        if new_request:
            container.resources.requests["memory"] = new_request
        else:
            # Default request = 50% of limit
            limit_bytes = _parse_k8s_quantity(new_limit)
            req_mib = max(1, limit_bytes // (2 * 1024 * 1024))
            container.resources.requests["memory"] = f"{req_mib}Mi"

        old_req = (container.resources.requests or {}).get("memory", "?")
        apps.patch_namespaced_deployment(deployment, namespace, dep)
        return (f"Memory updated for {deployment}: "
                f"limit {old_limit} -> {new_limit}, "
                f"request -> {container.resources.requests['memory']}")
    except Exception as e:
        return f"Failed to increase memory for {deployment}: {e}"


def scale_up(namespace: str, deployment: str, replicas: int) -> str:
    """Scale a deployment to the specified number of replicas."""
    try:
        apps = _apps()
        dep = apps.read_namespaced_deployment(deployment, namespace)
        old = dep.spec.replicas
        dep.spec.replicas = replicas
        apps.patch_namespaced_deployment(deployment, namespace, dep)
        return f"Scaled {deployment}: {old} -> {replicas} replicas"
    except Exception as e:
        return f"Failed to scale {deployment}: {e}"


def restart_deployment(namespace: str, deployment: str) -> str:
    """Trigger a rolling restart of a deployment (kubectl rollout restart equivalent)."""
    try:
        apps = _apps()
        now = datetime.now(timezone.utc).isoformat()
        patch = {
            "spec": {
                "template": {
                    "metadata": {
                        "annotations": {"kubectl.kubernetes.io/restartedAt": now}
                    }
                }
            }
        }
        apps.patch_namespaced_deployment(deployment, namespace, patch)
        return f"Rolling restart triggered for {deployment} in {namespace}"
    except Exception as e:
        return f"Failed to restart {deployment}: {e}"


def rollback_deployment(namespace: str, deployment: str) -> str:
    """Roll back a deployment to its previous revision."""
    try:
        import subprocess
        result = subprocess.run(
            ["kubectl", "rollout", "undo", f"deployment/{deployment}", "-n", namespace],
            capture_output=True, text=True, timeout=30,
        )
        if result.returncode == 0:
            return f"Rolled back {deployment}: {result.stdout.strip()}"
        return f"Rollback failed for {deployment}: {result.stderr.strip()}"
    except Exception as e:
        return f"Failed to rollback {deployment}: {e}"


def fix_image(namespace: str, deployment: str, new_image: str) -> str:
    """Update the container image for a deployment."""
    try:
        apps = _apps()
        dep = apps.read_namespaced_deployment(deployment, namespace)
        containers = dep.spec.template.spec.containers or []
        if not containers:
            return f"No containers found in deployment {deployment}"
        old_image = containers[0].image
        containers[0].image = new_image
        apps.patch_namespaced_deployment(deployment, namespace, dep)
        return f"Image updated for {deployment}: {old_image} -> {new_image}"
    except Exception as e:
        return f"Failed to update image for {deployment}: {e}"


def fix_env_var(namespace: str, deployment: str, env_var: str, new_value: str) -> str:
    """Set or update a specific environment variable on a deployment.
    Use for config errors like wrong service addresses, bad ports, or misconfigured URLs.
    """
    try:
        apps = _apps()
        dep = apps.read_namespaced_deployment(deployment, namespace)
        containers = dep.spec.template.spec.containers or []
        if not containers:
            return f"No containers found in deployment {deployment}"

        container = containers[0]
        env_list = container.env or []
        old_value = None
        updated = False
        for ev in env_list:
            if ev.name == env_var:
                old_value = ev.value
                ev.value = new_value
                ev.value_from = None
                updated = True
                break
        if not updated:
            env_list.append(k8s_client.V1EnvVar(name=env_var, value=new_value))
        container.env = env_list
        apps.patch_namespaced_deployment(deployment, namespace, dep)
        if old_value is not None:
            return f"Env var {env_var} updated: '{old_value}' -> '{new_value}' on {deployment}"
        return f"Env var {env_var} set to '{new_value}' on {deployment}"
    except Exception as e:
        return f"Failed to update env var {env_var} on {deployment}: {e}"


def increase_cpu(namespace: str, deployment: str, new_limit: str,
                 new_request: Optional[str] = None) -> str:
    """Increase CPU limit (and optionally request) for a deployment.
    Use for CPU throttling faults where container_cpu_cfs_throttled_periods_total is high.
    new_limit: K8s CPU quantity e.g. '500m', '2'
    """
    try:
        apps = _apps()
        dep = apps.read_namespaced_deployment(deployment, namespace)
        containers = dep.spec.template.spec.containers or []
        if not containers:
            return f"No containers found in deployment {deployment}"
        container = containers[0]
        if container.resources is None:
            container.resources = k8s_client.V1ResourceRequirements()
        if container.resources.limits is None:
            container.resources.limits = {}
        if container.resources.requests is None:
            container.resources.requests = {}
        old_limit = container.resources.limits.get("cpu", "?")
        container.resources.limits["cpu"] = new_limit
        if new_request:
            container.resources.requests["cpu"] = new_request
        apps.patch_namespaced_deployment(deployment, namespace, dep)
        return f"CPU updated for {deployment}: limit {old_limit} -> {new_limit}"
    except Exception as e:
        return f"Failed to increase CPU for {deployment}: {e}"


def fix_readiness_probe(namespace: str, deployment: str,
                        path: Optional[str] = None, port: Optional[int] = None,
                        initial_delay_seconds: Optional[int] = None,
                        period_seconds: Optional[int] = None,
                        failure_threshold: Optional[int] = None) -> str:
    """Fix a misconfigured readiness probe (wrong path, port, or timing).
    Use when pods never become Ready despite the app running fine.
    Only updates the fields you specify — leaves others unchanged.
    """
    try:
        apps = _apps()
        dep = apps.read_namespaced_deployment(deployment, namespace)
        container = dep.spec.template.spec.containers[0]
        probe = container.readiness_probe
        if probe is None:
            return f"No readiness probe configured on {deployment}. Cannot fix what doesn't exist."
        if probe.http_get and path:
            probe.http_get.path = path
        if probe.http_get and port:
            probe.http_get.port = port
        if initial_delay_seconds is not None:
            probe.initial_delay_seconds = initial_delay_seconds
        if period_seconds is not None:
            probe.period_seconds = period_seconds
        if failure_threshold is not None:
            probe.failure_threshold = failure_threshold
        apps.patch_namespaced_deployment(deployment, namespace, dep)
        return f"Readiness probe updated on {deployment}: path={path} port={port} initialDelay={initial_delay_seconds}s period={period_seconds}s"
    except Exception as e:
        return f"Failed to fix readiness probe on {deployment}: {e}"


def fix_liveness_probe(namespace: str, deployment: str,
                       path: Optional[str] = None, port: Optional[int] = None,
                       initial_delay_seconds: Optional[int] = None,
                       period_seconds: Optional[int] = None,
                       failure_threshold: Optional[int] = None) -> str:
    """Fix a misconfigured liveness probe that is too aggressive, causing unnecessary restarts.
    Only updates the fields you specify — leaves others unchanged.
    """
    try:
        apps = _apps()
        dep = apps.read_namespaced_deployment(deployment, namespace)
        container = dep.spec.template.spec.containers[0]
        probe = container.liveness_probe
        if probe is None:
            return f"No liveness probe configured on {deployment}."
        if probe.http_get and path:
            probe.http_get.path = path
        if probe.http_get and port:
            probe.http_get.port = port
        if initial_delay_seconds is not None:
            probe.initial_delay_seconds = initial_delay_seconds
        if period_seconds is not None:
            probe.period_seconds = period_seconds
        if failure_threshold is not None:
            probe.failure_threshold = failure_threshold
        apps.patch_namespaced_deployment(deployment, namespace, dep)
        return f"Liveness probe updated on {deployment}: initialDelay={initial_delay_seconds}s period={period_seconds}s failureThreshold={failure_threshold}"
    except Exception as e:
        return f"Failed to fix liveness probe on {deployment}: {e}"


def patch_hpa(namespace: str, deployment: str,
              min_replicas: Optional[int] = None,
              max_replicas: Optional[int] = None,
              target_cpu_percent: Optional[int] = None) -> str:
    """Update a HorizontalPodAutoscaler for a deployment.
    Use for faults where HPA is scaling incorrectly, not scaling enough, or blocking rollouts.
    Only updates the fields you specify.
    """
    try:
        hpa_api = k8s_client.AutoscalingV1Api()
        hpa_list = hpa_api.list_namespaced_horizontal_pod_autoscaler(namespace)
        hpa = next(
            (h for h in hpa_list.items
             if h.spec.scale_target_ref.name == deployment),
            None
        )
        if hpa is None:
            return f"No HPA found targeting deployment {deployment} in {namespace}."
        hpa_name = hpa.metadata.name
        if min_replicas is not None:
            hpa.spec.min_replicas = min_replicas
        if max_replicas is not None:
            hpa.spec.max_replicas = max_replicas
        if target_cpu_percent is not None:
            hpa.spec.target_cpu_utilization_percentage = target_cpu_percent
        hpa_api.patch_namespaced_horizontal_pod_autoscaler(hpa_name, namespace, hpa)
        return (f"HPA {hpa_name} updated: min={min_replicas} max={max_replicas} "
                f"targetCPU={target_cpu_percent}%")
    except Exception as e:
        return f"Failed to patch HPA for {deployment}: {e}"


def drain_node(namespace: str, service: str) -> str:
    """Cordon and drain the node running this service's pods.
    HIGH BLAST RADIUS — use only when the node has MemoryPressure or DiskPressure.
    Pods will be rescheduled on other nodes.
    """
    try:
        pods = _v1().list_namespaced_pod(namespace, label_selector=f"app={service}")
        node_names = list({p.spec.node_name for p in pods.items if p.spec.node_name})
        if not node_names:
            return f"No nodes found for {service} in {namespace}."
        results = []
        import subprocess
        for node in node_names:
            r = subprocess.run(
                ["kubectl", "drain", node, "--ignore-daemonsets",
                 "--delete-emptydir-data", "--force", "--timeout=120s"],
                capture_output=True, text=True, timeout=150,
            )
            if r.returncode == 0:
                results.append(f"Node {node}: drained successfully")
            else:
                results.append(f"Node {node}: drain failed — {r.stderr.strip()[:100]}")
        return "\n".join(results)
    except Exception as e:
        return f"Failed to drain node for {service}: {e}"


def fix_service_selector(namespace: str, service: str,
                         selector_key: str, selector_value: str) -> str:
    """Fix a Kubernetes Service selector so it correctly targets the deployment's pods.
    Use when a service has no ready endpoints (connection refused at service level)
    but the deployment's pods are actually running and healthy.
    """
    try:
        v1 = _v1()
        svc = v1.read_namespaced_service(service, namespace)
        old_selector = dict(svc.spec.selector or {})
        if svc.spec.selector is None:
            svc.spec.selector = {}
        svc.spec.selector[selector_key] = selector_value
        v1.patch_namespaced_service(service, namespace, svc)
        return (f"Service {service} selector updated: "
                f"{old_selector} -> {svc.spec.selector}")
    except Exception as e:
        return f"Failed to fix service selector for {service}: {e}"


# ── NETWORK DIAGNOSTIC TOOLS ──────────────────────────────────────────────────

def get_network_policies(namespace: str, service: str) -> str:
    """List NetworkPolicy objects and which ones apply to this service's pods.
    Use to diagnose network_policy_block faults where policies deny all ingress/egress.
    """
    try:
        net_api = k8s_client.NetworkingV1Api()
        policies = net_api.list_namespaced_network_policy(namespace)

        pods = _v1().list_namespaced_pod(namespace, label_selector=f"app={service}")
        pod_labels = {}
        if pods.items:
            pod_labels = pods.items[0].metadata.labels or {}

        if not policies.items:
            return f"No NetworkPolicies in {namespace} — traffic is unrestricted by policy"

        lines = [f"NetworkPolicies in {namespace} (pod labels for {service}: {dict(list(pod_labels.items())[:4])}):\n"]
        for pol in policies.items:
            sel_labels = (pol.spec.pod_selector.match_labels or {}) if pol.spec.pod_selector else {}
            applies = not sel_labels or all(pod_labels.get(k) == v for k, v in sel_labels.items())
            lines.append(f"  Policy: {pol.metadata.name}  targets_this_service={applies}")
            lines.append(f"    policyTypes: {pol.spec.policy_types or []}")
            ingress = pol.spec.ingress
            egress  = pol.spec.egress
            if ingress is not None:
                lines.append(f"    ingress: {'DENY ALL' if not ingress else f'{len(ingress)} rule(s)'}")
            if egress is not None:
                lines.append(f"    egress:  {'DENY ALL' if not egress else f'{len(egress)} rule(s)'}")
        return "\n".join(lines)
    except Exception as e:
        return f"Failed to get network policies: {e}"


def check_pod_connectivity(namespace: str, pod_name: str,
                           target_host: str, target_port: int) -> str:
    """Test TCP connectivity from inside a pod to a target host:port.
    Critical for diagnosing network_partition, latency, packet_loss, and bandwidth faults.
    Uses bash /dev/tcp — works without nc/curl inside the container.
    Returns REACHABLE or UNREACHABLE with timing.
    """
    import subprocess
    cmd = (
        f"START=$(date +%s%3N); "
        f"timeout 5 bash -c 'echo > /dev/tcp/{target_host}/{target_port}' 2>/dev/null "
        f"&& echo REACHABLE $(($(date +%s%3N)-START))ms "
        f"|| echo UNREACHABLE $(($(date +%s%3N)-START))ms"
    )
    try:
        result = subprocess.run(
            ["kubectl", "exec", pod_name, "-n", namespace, "--", "sh", "-c", cmd],
            capture_output=True, text=True, timeout=15,
        )
        output = (result.stdout + result.stderr).strip()
        return f"Connectivity {pod_name} -> {target_host}:{target_port}: {output}"
    except subprocess.TimeoutExpired:
        return f"Connectivity check timed out — {target_host}:{target_port} is unreachable"
    except Exception as e:
        return f"Connectivity check failed: {e}"


def check_dns_resolution(namespace: str, pod_name: str, hostname: str) -> str:
    """Test DNS resolution for a hostname from inside a pod.
    Use to diagnose dns_failure and dns_random_response faults.
    Shows resolved IP and nameserver config from /etc/resolv.conf.
    """
    import subprocess
    cmd = (
        f"echo '--- DNS lookup ---' && "
        f"(getent hosts {hostname} 2>/dev/null || nslookup {hostname} 2>&1 | tail -6) && "
        f"echo '--- /etc/resolv.conf ---' && cat /etc/resolv.conf"
    )
    try:
        result = subprocess.run(
            ["kubectl", "exec", pod_name, "-n", namespace, "--", "sh", "-c", cmd],
            capture_output=True, text=True, timeout=12,
        )
        output = (result.stdout + result.stderr).strip()
        return f"DNS check for '{hostname}' from {pod_name}:\n{output}"
    except Exception as e:
        return f"DNS check failed: {e}"


def check_http_endpoint(namespace: str, pod_name: str,
                        path: str = "/", port: int = 8080) -> str:
    """Make an HTTP request from inside a pod — returns status code, headers, latency.
    Use to detect http_abort, http_error_500/503, http_delay, http_header_corrupt.
    Tries wget first (most containers), falls back to curl.
    """
    import subprocess
    url = f"http://localhost:{port}{path}"
    cmd = (
        f"START=$(date +%s%3N); "
        f"(wget -S -q -O /dev/null --timeout=5 {url} 2>&1 "
        f"|| curl -sv --max-time 5 {url} 2>&1 | head -20); "
        f"echo latency=$(($(date +%s%3N)-START))ms"
    )
    try:
        result = subprocess.run(
            ["kubectl", "exec", pod_name, "-n", namespace, "--", "sh", "-c", cmd],
            capture_output=True, text=True, timeout=15,
        )
        output = (result.stdout + result.stderr).strip()[:800]
        return f"HTTP check {url} from {pod_name}:\n{output}"
    except Exception as e:
        return f"HTTP check failed: {e}"


def get_pod_time(namespace: str, pod_name: str) -> str:
    """Get the current system time inside a pod and compare against UTC.
    Use to detect clock_skew faults (TimeChaos). A difference > 30s is significant.
    """
    import subprocess
    cmd = "date -u '+%Y-%m-%dT%H:%M:%SZ'"
    try:
        result = subprocess.run(
            ["kubectl", "exec", pod_name, "-n", namespace, "--", "sh", "-c", cmd],
            capture_output=True, text=True, timeout=10,
        )
        pod_time = (result.stdout + result.stderr).strip()
        host_time = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        return (
            f"Clock check for {pod_name}:\n"
            f"  Pod time  (UTC): {pod_time}\n"
            f"  Host time (UTC): {host_time}"
        )
    except Exception as e:
        return f"Clock check failed: {e}"


def get_resource_quotas(namespace: str) -> str:
    """List ResourceQuota objects in the namespace and their current usage vs limits.
    Use to diagnose resource_quota_exceeded when pods cannot schedule.
    """
    try:
        quotas = _v1().list_namespaced_resource_quota(namespace)
        if not quotas.items:
            return f"No ResourceQuota objects in {namespace} — quota not enforced"
        lines = [f"ResourceQuotas in {namespace}:"]
        for q in quotas.items:
            lines.append(f"  Quota: {q.metadata.name}")
            hard = q.status.hard or {}
            used = q.status.used or {}
            for resource in sorted(hard.keys()):
                h = hard.get(resource, "?")
                u = used.get(resource, "0")
                at_limit = " ← AT LIMIT" if u == h else ""
                lines.append(f"    {resource:<35} used={u}  limit={h}{at_limit}")
        return "\n".join(lines)
    except Exception as e:
        return f"Failed to get resource quotas: {e}"


def get_hpa_status(namespace: str, deployment: str) -> str:
    """Return HorizontalPodAutoscaler config and current scaling state.
    Use to diagnose hpa_max_capacity when HPA is preventing scale-out under load.
    """
    try:
        hpa_api = k8s_client.AutoscalingV1Api()
        hpa_list = hpa_api.list_namespaced_horizontal_pod_autoscaler(namespace)
        hpa = next(
            (h for h in hpa_list.items if h.spec.scale_target_ref.name == deployment),
            None,
        )
        if hpa is None:
            return f"No HPA targeting {deployment} in {namespace}"
        spec   = hpa.spec
        status = hpa.status
        lines  = [f"HPA for {deployment} in {namespace}:"]
        lines.append(f"  Min replicas:     {spec.min_replicas}")
        lines.append(f"  Max replicas:     {spec.max_replicas}")
        lines.append(f"  Current replicas: {status.current_replicas}")
        lines.append(f"  Desired replicas: {status.desired_replicas}")
        lines.append(f"  Target CPU:       {spec.target_cpu_utilization_percentage}%")
        if status.current_cpu_utilization_percentage is not None:
            lines.append(f"  Current CPU:      {status.current_cpu_utilization_percentage}%")
        if status.last_scale_time:
            lines.append(f"  Last scaled:      {status.last_scale_time}")
        if status.current_replicas == spec.max_replicas:
            lines.append(f"  *** AT MAX REPLICAS — cannot scale further ***")
        return "\n".join(lines)
    except Exception as e:
        return f"Failed to get HPA for {deployment}: {e}"


def list_secrets(namespace: str, service: str) -> str:
    """List secrets referenced by a deployment and whether each one exists.
    Use to diagnose missing_secret faults where pods fail to start due to absent secrets.
    """
    try:
        dep = _apps().read_namespaced_deployment(service, namespace)
    except Exception as e:
        return f"Deployment '{service}' not found: {e}"

    referenced: set[str] = set()
    spec = dep.spec.template.spec
    for vol in (spec.volumes or []):
        if vol.secret:
            referenced.add(vol.secret.secret_name)
    for c in (spec.containers or []):
        for ev in (c.env or []):
            if ev.value_from and ev.value_from.secret_key_ref:
                referenced.add(ev.value_from.secret_key_ref.name)
        for ef in (c.env_from or []):
            if ef.secret_ref:
                referenced.add(ef.secret_ref.name)

    if not referenced:
        return f"{service} does not reference any secrets"

    lines = [f"Secrets referenced by {service} in {namespace}:"]
    for name in sorted(referenced):
        try:
            _v1().read_namespaced_secret(name, namespace)
            lines.append(f"  {name}: EXISTS")
        except Exception:
            lines.append(f"  {name}: MISSING ← likely cause of pod failure")
    return "\n".join(lines)


def list_configmaps(namespace: str, service: str) -> str:
    """List ConfigMaps referenced by a deployment and whether each one exists.
    Use to diagnose missing_configmap faults where pods cannot mount config.
    """
    try:
        dep = _apps().read_namespaced_deployment(service, namespace)
    except Exception as e:
        return f"Deployment '{service}' not found: {e}"

    referenced: set[str] = set()
    spec = dep.spec.template.spec
    for vol in (spec.volumes or []):
        if vol.config_map:
            referenced.add(vol.config_map.name)
    for c in (spec.containers or []):
        for ef in (c.env_from or []):
            if ef.config_map_ref:
                referenced.add(ef.config_map_ref.name)
        for ev in (c.env or []):
            if ev.value_from and ev.value_from.config_map_key_ref:
                referenced.add(ev.value_from.config_map_key_ref.name)

    if not referenced:
        return f"{service} does not reference any ConfigMaps"

    lines = [f"ConfigMaps referenced by {service} in {namespace}:"]
    for name in sorted(referenced):
        try:
            _v1().read_namespaced_config_map(name, namespace)
            lines.append(f"  {name}: EXISTS")
        except Exception:
            lines.append(f"  {name}: MISSING ← likely cause of mount failure")
    return "\n".join(lines)


# ── ADDITIONAL WRITE TOOLS ─────────────────────────────────────────────────────

def uncordon_node(namespace: str, service: str) -> str:
    """Uncordon the node running this service's pods so scheduling resumes.
    Use when get_node_status shows a node is cordoned (node_not_ready fault).
    """
    import subprocess
    try:
        pods = _v1().list_namespaced_pod(namespace, label_selector=f"app={service}")
        node_names = list({p.spec.node_name for p in pods.items if p.spec.node_name})
        if not node_names:
            # Fall back: find any cordoned/NotReady node
            nodes = _v1().list_node()
            node_names = [
                n.metadata.name for n in nodes.items
                if any(c.type == "Ready" and c.status != "True"
                       for c in (n.status.conditions or []))
            ]
        if not node_names:
            return "No cordoned or NotReady nodes found"
        results = []
        for node in node_names:
            r = subprocess.run(
                ["kubectl", "uncordon", node],
                capture_output=True, text=True, timeout=30,
            )
            results.append(
                f"Node {node}: {'uncordoned' if r.returncode == 0 else 'failed — ' + r.stderr.strip()[:80]}"
            )
        return "\n".join(results)
    except Exception as e:
        return f"Failed to uncordon node: {e}"


def delete_network_policy(namespace: str, policy_name: str) -> str:
    """Delete a NetworkPolicy that is blocking traffic to/from a service.
    Use when get_network_policies shows a deny-all policy causing the fault.
    High care: verify the policy was injected as a fault before deleting.
    """
    try:
        k8s_client.NetworkingV1Api().delete_namespaced_network_policy(policy_name, namespace)
        return f"NetworkPolicy '{policy_name}' deleted from '{namespace}'"
    except Exception as e:
        return f"Failed to delete NetworkPolicy '{policy_name}': {e}"


def patch_resource_quota(namespace: str, quota_name: str,
                         cpu_limit: Optional[str] = None,
                         memory_limit: Optional[str] = None,
                         pod_limit: Optional[int] = None) -> str:
    """Increase ResourceQuota limits when pods cannot schedule due to quota exhaustion.
    Use when get_resource_quotas shows used == hard for cpu, memory, or pods.
    Only updates the fields you specify.
    """
    try:
        quota = _v1().read_namespaced_resource_quota(quota_name, namespace)
        hard = dict(quota.spec.hard or {})
        old_hard = dict(hard)
        if cpu_limit:
            hard["limits.cpu"]   = cpu_limit
            hard["requests.cpu"] = cpu_limit
        if memory_limit:
            hard["limits.memory"]   = memory_limit
            hard["requests.memory"] = memory_limit
        if pod_limit is not None:
            hard["pods"] = str(pod_limit)
        quota.spec.hard = hard
        _v1().patch_namespaced_resource_quota(quota_name, namespace, quota)
        return f"ResourceQuota '{quota_name}' updated: {old_hard} -> {hard}"
    except Exception as e:
        return f"Failed to patch ResourceQuota '{quota_name}': {e}"


def list_chaos_objects(namespace: str) -> str:
    """List all active Chaos Mesh fault injections in the namespace.

    Use when a service appears healthy from the K8s control plane but is experiencing
    CPU stress, network partition/latency/loss/bandwidth, clock skew, HTTP errors, DNS
    failures, or pod kills that are invisible to normal K8s tooling.
    If chaos objects are present, use delete_chaos_object to remove them.
    """
    try:
        custom = k8s_client.CustomObjectsApi()
        group, version = "chaos-mesh.org", "v1alpha1"
        chaos_kinds = [
            ("stresschaos",  "StressChaos"),
            ("networkchaos", "NetworkChaos"),
            ("timechaos",    "TimeChaos"),
            ("httpchaos",    "HTTPChaos"),
            ("dnschaos",     "DNSChaos"),
            ("podchaos",     "PodChaos"),
        ]
        found = []
        for plural, kind in chaos_kinds:
            try:
                objs = custom.list_namespaced_custom_object(group, version, namespace, plural)
                for item in objs.get("items", []):
                    name = item["metadata"]["name"]
                    selector = item.get("spec", {}).get("selector", {})
                    app_label = selector.get("labelSelectors", {}).get("app", "?")
                    phase = (item.get("status", {})
                             .get("experiment", {})
                             .get("phase", "unknown"))
                    found.append(
                        f"  {kind}/{name}  target_app={app_label}  phase={phase}"
                    )
            except Exception:
                continue  # CRD may not exist or no RBAC permission for this kind
        if not found:
            return f"No active Chaos Mesh objects found in {namespace}"
        lines = [f"Active Chaos Mesh fault injections in {namespace}:"] + found
        lines.append("\nUse delete_chaos_object(namespace, kind, name) to remove a fault.")
        return "\n".join(lines)
    except Exception as e:
        return f"Failed to list chaos objects: {e}"


def delete_chaos_object(namespace: str, kind: str, name: str) -> str:
    """Delete a Chaos Mesh fault injection to immediately restore normal cluster behaviour.

    Use only after list_chaos_objects confirms an active chaos object is causing the fault.
    kind must be one of: StressChaos, NetworkChaos, TimeChaos, HTTPChaos, DNSChaos, PodChaos.
    Removing the object stops the injection — the affected pods recover within ~30s.
    """
    import subprocess
    try:
        r = subprocess.run(
            ["kubectl", "delete", kind.lower(), name, "-n", namespace, "--ignore-not-found"],
            capture_output=True, text=True, timeout=90,
        )
        if r.returncode == 0:
            out = r.stdout.strip() or f"{kind}/{name} deleted"
            return f"Chaos object removed: {out}\nFault injection stopped — cluster should recover within 30s."
        return f"Failed to delete {kind}/{name}: {r.stderr.strip()}"
    except subprocess.TimeoutExpired:
        return f"Delete timed out — {kind}/{name} may still be active"
    except Exception as e:
        return f"Failed to delete chaos object: {e}"


def collect_diagnostics(namespace: str, deployment: str) -> str:
    """Collect diagnostic information without making any changes. Safe fallback."""
    lines = [f"Diagnostics collected for {deployment} in {namespace}."]
    lines.append("No cluster changes were made.")
    lines.append("Recommend: manual review by on-call engineer.")
    return "\n".join(lines)


# ── Tool registry for the agent ───────────────────────────────────────────────

READ_TOOLS = {
    # Core K8s observability
    "get_pod_status":        get_pod_status,
    "get_pod_logs":          get_pod_logs,
    "get_k8s_events":        get_k8s_events,
    "query_prometheus":      query_prometheus,
    "get_resource_config":   get_resource_config,
    "get_service_endpoints": get_service_endpoints,
    "get_node_status":       get_node_status,
    "list_pods_in_namespace":list_pods_in_namespace,
    # Network diagnostics
    "get_network_policies":  get_network_policies,
    "check_pod_connectivity":check_pod_connectivity,
    "check_dns_resolution":  check_dns_resolution,
    "check_http_endpoint":   check_http_endpoint,
    # Clock / quota / scaling
    "get_pod_time":          get_pod_time,
    "get_resource_quotas":   get_resource_quotas,
    "get_hpa_status":        get_hpa_status,
    # Secret / ConfigMap existence
    "list_secrets":          list_secrets,
    "list_configmaps":       list_configmaps,
    # Loki log queries
    "query_loki":            query_loki,
    # Chaos Mesh introspection
    "list_chaos_objects":    list_chaos_objects,
}

WRITE_TOOLS = {
    # Resource fixes
    "increase_memory":       increase_memory,
    "increase_cpu":          increase_cpu,
    "scale_up":              scale_up,
    "patch_hpa":             patch_hpa,
    "patch_resource_quota":  patch_resource_quota,
    # Deployment lifecycle
    "restart_deployment":    restart_deployment,
    "rollback_deployment":   rollback_deployment,
    "fix_image":             fix_image,
    # Config fixes
    "fix_env_var":           fix_env_var,
    "fix_readiness_probe":   fix_readiness_probe,
    "fix_liveness_probe":    fix_liveness_probe,
    "fix_service_selector":  fix_service_selector,
    # Infrastructure
    "drain_node":            drain_node,
    "uncordon_node":         uncordon_node,
    "delete_network_policy": delete_network_policy,
    # Chaos Mesh remediation
    "delete_chaos_object":   delete_chaos_object,
    # Escalation
    "collect_diagnostics":   collect_diagnostics,
}

ALL_TOOLS = {**READ_TOOLS, **WRITE_TOOLS}
