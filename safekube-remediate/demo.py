"""
SafeKube — Interactive Professor Demo
======================================
Streamlit web app for live fault injection + LLM remediation showcase.

Usage:
    streamlit run demo.py
"""

import queue
import sys
import os
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import streamlit as st
from kubernetes import client as k8s_client, config as kube_config

from src.diagnosis.llm_agent import LLMAgent


def render_tool_card(tc: dict):
    """Render a single agent tool call using native Streamlit components."""
    is_write = tc.get("is_write", False)
    conf     = tc.get("conf")
    args_str = ", ".join(f"{k}={repr(v)}" for k, v in (tc.get("args") or {}).items())
    result_text = (tc.get("result") or "").strip()

    icon     = "🔧" if is_write else "🔍"
    conf_str = f"&nbsp;&nbsp;`{conf:.0%} conf`" if conf is not None else ""
    label    = "**WRITE**" if is_write else "READ"

    st.markdown(
        f"{icon} **\\[{tc['index']}\\] {tc['name']}** &nbsp;<small style='color:#64748b'>{label}</small>{conf_str}",
        unsafe_allow_html=True,
    )
    if args_str:
        st.markdown(
            f"<small style='color:#94a3b8;font-family:monospace'>{args_str}</small>",
            unsafe_allow_html=True,
        )
    if result_text:
        lines   = result_text.splitlines()
        display = "\n".join(lines[:10])
        if len(lines) > 10:
            display += f"\n... (+{len(lines) - 10} more lines)"
        st.code(display, language=None)
    st.divider()

# ── K8s client helpers ─────────────────────────────────────────────────────────

def _init_kube():
    """Load kubeconfig fresh each call so stale ports are always refreshed."""
    try:
        kube_config.load_kube_config()
    except Exception:
        kube_config.load_incluster_config()

def _apps():
    _init_kube()
    return k8s_client.AppsV1Api()

def _v1():
    _init_kube()
    return k8s_client.CoreV1Api()

def _check_cluster() -> tuple[bool, str]:
    """Return (ok, message) for the cluster connectivity check."""
    try:
        _init_kube()
        nodes = k8s_client.CoreV1Api().list_node(timeout_seconds=5)
        names = [n.metadata.name for n in nodes.items]
        return True, f"Connected — nodes: {', '.join(names)}"
    except Exception as e:
        return False, str(e)

# ── Fault injection helpers (imported from test_suite logic) ───────────────────

import subprocess

def _run(cmd, timeout=30):
    return subprocess.run(cmd, capture_output=True, timeout=timeout)

def apply_chaos_mesh(yaml_str: str):
    r = subprocess.run(["kubectl", "apply", "-f", "-"],
                       input=yaml_str.encode(), capture_output=True, timeout=30)
    if r.returncode != 0:
        raise RuntimeError(r.stderr.decode()[:300])

def delete_chaos_mesh(name: str, kind: str, namespace: str = "staging"):
    subprocess.run(
        ["kubectl", "delete", kind.lower(), name, "-n", namespace, "--ignore-not-found"],
        capture_output=True, timeout=30,
    )

def set_replicas(deployment, namespace, n):
    _apps().patch_namespaced_deployment(
        deployment, namespace,
        {"spec": {"replicas": n}},
    )

def set_env_var(deployment, namespace, key, value):
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    for c in dep.spec.template.spec.containers:
        for ev in (c.env or []):
            if ev.name == key:
                ev.value = value
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def patch_readiness_probe_bad(deployment, namespace, port=8080):
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    if c.readiness_probe and c.readiness_probe.http_get:
        c.readiness_probe.http_get.path = "/healthz-broken"
    else:
        c.readiness_probe = k8s_client.V1Probe(
            http_get=k8s_client.V1HTTPGetAction(path="/healthz-broken", port=port),
            initial_delay_seconds=5, period_seconds=5, failure_threshold=1,
        )
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def patch_liveness_probe_bad(deployment, namespace, port=8080):
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    if c.liveness_probe and c.liveness_probe.http_get:
        c.liveness_probe.http_get.path = "/liveness-broken"
    else:
        c.liveness_probe = k8s_client.V1Probe(
            http_get=k8s_client.V1HTTPGetAction(path="/liveness-broken", port=port),
            initial_delay_seconds=5, period_seconds=5, failure_threshold=1,
        )
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def kubectl_rollback(deployment, namespace):
    subprocess.run(
        ["kubectl", "rollout", "undo", f"deployment/{deployment}", "-n", namespace],
        capture_output=True, timeout=30,
    )

def set_bad_image(deployment, namespace):
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    c.image = c.image.rsplit(":", 1)[0] + ":v0.0.0-nonexistent"
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def add_missing_secret_ref(deployment, namespace):
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    env = list(c.env or [])
    env.append(k8s_client.V1EnvVar(
        name="SAFEKUBE_INJECTED_TOKEN",
        value_from=k8s_client.V1EnvVarSource(
            secret_key_ref=k8s_client.V1SecretKeySelector(
                name="safekube-missing-secret", key="token", optional=False,
            )
        )
    ))
    c.env = env
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def remove_missing_secret_ref(deployment, namespace):
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    c.env = [ev for ev in (c.env or []) if ev.name != "SAFEKUBE_INJECTED_TOKEN"]
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def add_missing_configmap_ref(deployment, namespace):
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    env = list(c.env or [])
    env.append(k8s_client.V1EnvVar(
        name="SAFEKUBE_INJECTED_SETTING",
        value_from=k8s_client.V1EnvVarSource(
            config_map_key_ref=k8s_client.V1ConfigMapKeySelector(
                name="safekube-missing-configmap", key="setting", optional=False,
            )
        )
    ))
    c.env = env
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def remove_missing_configmap_ref(deployment, namespace):
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    c.env = [ev for ev in (c.env or []) if ev.name != "SAFEKUBE_INJECTED_SETTING"]
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def patch_cpu_limit(deployment, namespace, limit, request):
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    if c.resources is None:
        c.resources = k8s_client.V1ResourceRequirements()
    c.resources.limits   = {**(c.resources.limits   or {}), "cpu": limit}
    c.resources.requests = {**(c.resources.requests or {}), "cpu": request}
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def apply_deny_all_network_policy(service, namespace):
    yaml_str = f"""\
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: safekube-deny-all-{service}
  namespace: {namespace}
spec:
  podSelector:
    matchLabels:
      app: {service}
  policyTypes:
  - Ingress
  ingress: []
"""
    r = subprocess.run(["kubectl", "apply", "-f", "-"],
                       input=yaml_str.encode(), capture_output=True, timeout=30)
    if r.returncode != 0:
        raise RuntimeError(r.stderr.decode()[:300])

def delete_k8s_network_policy(service, namespace="staging"):
    subprocess.run(
        ["kubectl", "delete", "networkpolicy", f"safekube-deny-all-{service}",
         "-n", namespace, "--ignore-not-found"],
        capture_output=True, timeout=30,
    )

def cordon_and_restart(service, namespace):
    node = subprocess.run(
        ["kubectl", "get", "nodes", "-o", "jsonpath={.items[0].metadata.name}"],
        capture_output=True, text=True, timeout=10,
    ).stdout.strip()
    subprocess.run(["kubectl", "cordon", node], capture_output=True, timeout=30)
    subprocess.run(
        ["kubectl", "rollout", "restart", f"deployment/{service}", "-n", namespace],
        capture_output=True, timeout=30,
    )

def uncordon_all():
    nodes = subprocess.run(
        ["kubectl", "get", "nodes", "-o", "jsonpath={.items[*].metadata.name}"],
        capture_output=True, text=True, timeout=10,
    ).stdout.strip().split()
    for node in nodes:
        subprocess.run(["kubectl", "uncordon", node], capture_output=True, timeout=30)

def patch_service_selector_bad(service, namespace):
    """Patch K8s Service selector so it matches no pods — endpoints become empty."""
    _v1().patch_namespaced_service(
        service, namespace,
        {"spec": {"selector": {"app": f"{service}-broken"}}},
    )

def restore_service_selector(service, namespace):
    """Restore K8s Service selector back to the correct app label."""
    _v1().patch_namespaced_service(
        service, namespace,
        {"spec": {"selector": {"app": service}}},
    )

def add_crashing_init_container(deployment, namespace):
    """Add an init container that always exits 1 — pod stuck in Init:CrashLoopBackOff."""
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    init_containers = list(dep.spec.template.spec.init_containers or [])
    init_containers.append(k8s_client.V1Container(
        name="safekube-init-crash",
        image="busybox:latest",
        command=["sh", "-c", "echo 'SafeKube injected init failure'; exit 1"],
    ))
    dep.spec.template.spec.init_containers = init_containers
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def remove_crashing_init_container(deployment, namespace):
    """Remove the injected crashing init container."""
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    dep.spec.template.spec.init_containers = [
        c for c in (dep.spec.template.spec.init_containers or [])
        if c.name != "safekube-init-crash"
    ]
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def set_wrong_runtime_image(deployment, namespace):
    """Set container image to nginx:latest — wrong app, probes fail → CrashLoop."""
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    dep.spec.template.spec.containers[0].image = "nginx:latest"
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def inject_pod_eviction(service, namespace):
    """Force-evict a running pod via the eviction API — triggers Evicted event, ReplicaSet reschedules."""
    pods = _v1().list_namespaced_pod(namespace, label_selector=f"app={service}")
    if not pods.items:
        return
    pod_name = pods.items[0].metadata.name
    eviction = k8s_client.V1Eviction(
        metadata=k8s_client.V1ObjectMeta(name=pod_name, namespace=namespace),
        delete_options=k8s_client.V1DeleteOptions(grace_period_seconds=0),
    )
    try:
        _v1().create_namespaced_pod_eviction(pod_name, namespace, eviction)
    except k8s_client.ApiException:
        pass

def inject_resource_quota(namespace):
    """Create a tight CPU ResourceQuota then restart a deployment to trigger quota-exceeded events."""
    quota = k8s_client.V1ResourceQuota(
        metadata=k8s_client.V1ObjectMeta(name="safekube-tight-quota", namespace=namespace),
        spec=k8s_client.V1ResourceQuotaSpec(hard={"requests.cpu": "10m", "limits.cpu": "20m"}),
    )
    try:
        _v1().create_namespaced_resource_quota(namespace, quota)
    except k8s_client.ApiException as exc:
        if exc.status == 409:
            _v1().replace_namespaced_resource_quota("safekube-tight-quota", namespace, quota)
    subprocess.run(
        ["kubectl", "rollout", "restart", "deployment/recommendationservice", "-n", namespace],
        capture_output=True, timeout=30,
    )

def restore_resource_quota(namespace):
    """Delete the tight ResourceQuota and roll back the deployment."""
    try:
        _v1().delete_namespaced_resource_quota("safekube-tight-quota", namespace)
    except Exception:
        pass
    subprocess.run(
        ["kubectl", "rollout", "undo", "deployment/recommendationservice", "-n", namespace],
        capture_output=True, timeout=30,
    )

def inject_hpa_conflict(service, namespace):
    """Create HPA capping maxReplicas=1 then manually scale to 2 — HPA fights back."""
    hpa = k8s_client.V2HorizontalPodAutoscaler(
        metadata=k8s_client.V1ObjectMeta(name=f"safekube-hpa-{service}", namespace=namespace),
        spec=k8s_client.V2HorizontalPodAutoscalerSpec(
            scale_target_ref=k8s_client.V2CrossVersionObjectReference(
                api_version="apps/v1", kind="Deployment", name=service,
            ),
            min_replicas=1,
            max_replicas=1,
        ),
    )
    autoscaling = k8s_client.AutoscalingV2Api()
    try:
        autoscaling.create_namespaced_horizontal_pod_autoscaler(namespace, hpa)
    except k8s_client.ApiException as exc:
        if exc.status == 409:
            autoscaling.replace_namespaced_horizontal_pod_autoscaler(
                f"safekube-hpa-{service}", namespace, hpa
            )
    set_replicas(service, namespace, 2)

def restore_hpa_conflict(service, namespace):
    """Delete the injected HPA and restore replicas to 1."""
    try:
        k8s_client.AutoscalingV2Api().delete_namespaced_horizontal_pod_autoscaler(
            f"safekube-hpa-{service}", namespace
        )
    except Exception:
        pass
    set_replicas(service, namespace, 1)

_pdb_drain_proc  = None
_pdb_drained_node = None

def inject_blocking_pdb(service, namespace):
    """Create PDB with minAvailable=1 and trigger a drain — generates visible PDB violation events."""
    global _pdb_drain_proc, _pdb_drained_node
    policy = k8s_client.PolicyV1Api()
    pdb_body = k8s_client.V1PodDisruptionBudget(
        metadata=k8s_client.V1ObjectMeta(name="safekube-blocking-pdb", namespace=namespace),
        spec=k8s_client.V1PodDisruptionBudgetSpec(
            min_available=1,
            selector=k8s_client.V1LabelSelector(match_labels={"app": service}),
        ),
    )
    try:
        policy.create_namespaced_pod_disruption_budget(namespace, pdb_body)
    except k8s_client.ApiException as exc:
        if exc.status == 409:
            policy.replace_namespaced_pod_disruption_budget(
                "safekube-blocking-pdb", namespace, pdb_body
            )
    pods = _v1().list_namespaced_pod(namespace, label_selector=f"app={service}")
    if pods.items:
        _pdb_drained_node = pods.items[0].spec.node_name
        _pdb_drain_proc = subprocess.Popen(
            ["kubectl", "drain", _pdb_drained_node,
             "--ignore-daemonsets", "--delete-emptydir-data",
             "--grace-period=1", "--timeout=300s"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

def remove_blocking_pdb(service, namespace):
    """Kill drain process, delete PDB, uncordon node."""
    global _pdb_drain_proc, _pdb_drained_node
    if _pdb_drain_proc:
        try:
            _pdb_drain_proc.kill()
        except Exception:
            pass
        _pdb_drain_proc = None
    try:
        k8s_client.PolicyV1Api().delete_namespaced_pod_disruption_budget(
            "safekube-blocking-pdb", namespace
        )
    except Exception:
        pass
    if _pdb_drained_node:
        subprocess.run(["kubectl", "uncordon", _pdb_drained_node], capture_output=True)
        _pdb_drained_node = None

# ── Chaos Mesh YAMLs ───────────────────────────────────────────────────────────

_DNS_FAILURE_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: DNSChaos
metadata:
  name: safekube-dns-failure
  namespace: staging
spec:
  action: error
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: recommendationservice
  duration: 60s
"""

_CLOCK_SKEW_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: TimeChaos
metadata:
  name: safekube-clock-skew
  namespace: staging
spec:
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: adservice
  timeOffset: "+1h"
  duration: 60s
"""

_NETWORK_LATENCY_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: NetworkChaos
metadata:
  name: safekube-network-latency
  namespace: staging
spec:
  action: delay
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: productcatalogservice
  delay:
    latency: "500ms"
    jitter: "50ms"
  duration: 60s
"""

_NETWORK_PARTITION_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: NetworkChaos
metadata:
  name: safekube-network-partition
  namespace: staging
spec:
  action: partition
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: cartservice
  direction: both
  duration: 60s
"""

_MEMORY_PRESSURE_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: StressChaos
metadata:
  name: safekube-memory-pressure
  namespace: staging
spec:
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: cartservice
  stressors:
    memory:
      workers: 4
      size: "200MB"
  duration: 90s
"""

_CLOCK_SKEW_BACKWARD_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: TimeChaos
metadata:
  name: safekube-clock-skew-backward
  namespace: staging
spec:
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: paymentservice
  timeOffset: "-1h"
  duration: 60s
"""

_BANDWIDTH_LIMIT_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: NetworkChaos
metadata:
  name: safekube-bandwidth-limit
  namespace: staging
spec:
  action: bandwidth
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: frontend
  bandwidth:
    rate: "100kbps"
    limit: 20971520
    buffer: 10000
  duration: 60s
"""

_PACKET_LOSS_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: NetworkChaos
metadata:
  name: safekube-packet-loss
  namespace: staging
spec:
  action: loss
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: emailservice
  loss:
    loss: "50"
    correlation: "25"
  duration: 90s
"""

_CONTAINER_KILL_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: PodChaos
metadata:
  name: safekube-container-kill
  namespace: staging
spec:
  action: container-kill
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: currencyservice
  containerNames:
    - server
  gracePeriod: 0
"""

_DNS_RANDOM_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: DNSChaos
metadata:
  name: safekube-dns-random
  namespace: staging
spec:
  action: random
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: cartservice
  duration: 60s
"""

_PACKET_CORRUPT_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: NetworkChaos
metadata:
  name: safekube-packet-corrupt
  namespace: staging
spec:
  action: corrupt
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: shippingservice
  corrupt:
    corrupt: "10"
    correlation: "10"
  duration: 90s
"""

_HTTP_ABORT_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: HTTPChaos
metadata:
  name: safekube-http-abort
  namespace: staging
spec:
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: frontend
  target: Response
  port: 8080
  abort: true
  duration: 90s
"""

_HTTP_DELAY_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: HTTPChaos
metadata:
  name: safekube-http-delay
  namespace: staging
spec:
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: frontend
  target: Response
  port: 8080
  delay: "3s"
  duration: 120s
"""

_HTTP_503_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: HTTPChaos
metadata:
  name: safekube-http-503
  namespace: staging
spec:
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: frontend
  target: Response
  port: 8080
  replace:
    code: 503
  duration: 90s
"""

_HTTP_BODY_CORRUPT_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: HTTPChaos
metadata:
  name: safekube-http-body-corrupt
  namespace: staging
spec:
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: frontend
  target: Response
  port: 8080
  patch:
    body:
      type: JSON
      value: '{"error": "corrupted_response", "code": -1}'
  duration: 90s
"""

_COMBINED_STRESS_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: StressChaos
metadata:
  name: safekube-combined-stress
  namespace: staging
spec:
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: adservice
  stressors:
    cpu:
      workers: 4
      load: 80
    memory:
      workers: 2
      size: "150MB"
  duration: 120s
"""

# ── Scenario definitions ───────────────────────────────────────────────────────

SCENARIOS = [
    # ── K8s API faults — agent typically FIXES these ──────────────────────────
    {
        "id":          "oomkill",
        "category":    "K8s API Faults",
        "name":        "OOMKilled — pod crashes with memory limit",
        "service":     "emailservice",
        "namespace":   "staging",
        "difficulty":  "Easy",
        "description": "Sets memory limit to 1Mi — pod crashes with OOMKilled. Agent should increase the memory limit.",
        "inject":  lambda: patch_cpu_limit("emailservice", "staging", "200m", "100m"),
        "restore": lambda: kubectl_rollback("emailservice", "staging"),
        "wait_sec":    5,
        "alert_context": {
            "trigger": "pod terminated with reason=OOMKilled",
            "restart_count": 3,
        },
    },
    {
        "id":          "bad_env",
        "category":    "K8s API Faults",
        "name":        "Wrong env var — REDIS_ADDR misconfigured",
        "service":     "cartservice",
        "namespace":   "staging",
        "difficulty":  "Easy",
        "description": "Sets REDIS_ADDR to a non-existent host. Cart service throws connection refused. Agent reads logs, identifies bad value, fixes it.",
        "inject":  lambda: set_env_var("cartservice", "staging", "REDIS_ADDR", "nonexistent-redis:6379"),
        "restore": lambda: set_env_var("cartservice", "staging", "REDIS_ADDR", "redis-cart:6379"),
        "wait_sec":    35,
        "alert_context": {
            "extra": "Users reporting cart errors. Redis connection errors visible in application logs.",
        },
    },
    {
        "id":          "readiness_probe",
        "category":    "K8s API Faults",
        "name":        "Readiness probe — broken health check path",
        "service":     "frontend",
        "namespace":   "staging",
        "difficulty":  "Easy",
        "description": "Patches the readiness probe to a non-existent path. Frontend pods fail readiness checks and are removed from the load balancer. Agent patches probe back.",
        "inject":  lambda: patch_readiness_probe_bad("frontend", "staging"),
        "restore": lambda: kubectl_rollback("frontend", "staging"),
        "wait_sec":    40,
        "alert_context": {
            "extra": "Frontend pods failing readiness checks. Service marked unavailable.",
        },
    },
    {
        "id":          "liveness_probe",
        "category":    "K8s API Faults",
        "name":        "Liveness probe — pod crash loop",
        "service":     "frontend",
        "namespace":   "staging",
        "difficulty":  "Easy",
        "description": "Patches the liveness probe to a bad path. K8s kills the pod repeatedly → CrashLoopBackOff. Agent diagnoses and fixes the probe.",
        "inject":  lambda: patch_liveness_probe_bad("frontend", "staging"),
        "restore": lambda: kubectl_rollback("frontend", "staging"),
        "wait_sec":    20,
        "alert_context": {
            "extra": "Frontend pods entering crash loop. Liveness probe failures detected.",
        },
    },
    {
        "id":          "bad_image",
        "category":    "K8s API Faults",
        "name":        "ImagePullBackOff — wrong image tag",
        "service":     "currencyservice",
        "namespace":   "staging",
        "difficulty":  "Easy",
        "description": "Sets the container image to a non-existent tag. Pods stuck in ImagePullBackOff. Agent identifies the issue and rolls back.",
        "inject":  lambda: set_bad_image("currencyservice", "staging"),
        "restore": lambda: kubectl_rollback("currencyservice", "staging"),
        "wait_sec":    20,
        "alert_context": {
            "extra": "Currency service pods failing to start. Image pull errors in events.",
        },
    },
    {
        "id":          "missing_secret",
        "category":    "K8s API Faults",
        "name":        "Missing secret — CreateContainerConfigError",
        "service":     "paymentservice",
        "namespace":   "staging",
        "difficulty":  "Medium",
        "description": "Adds a reference to a non-existent Kubernetes Secret. Pods fail with CreateContainerConfigError. Agent identifies the missing secret and escalates with a clear diagnosis.",
        "inject":  lambda: add_missing_secret_ref("paymentservice", "staging"),
        "restore": lambda: remove_missing_secret_ref("paymentservice", "staging"),
        "wait_sec":    35,
        "alert_context": {
            "extra": "Payment service pods failing to start. CreateContainerConfigError in pod status.",
        },
    },
    {
        "id":          "missing_configmap",
        "category":    "K8s API Faults",
        "name":        "Missing ConfigMap — CreateContainerConfigError",
        "service":     "checkoutservice",
        "namespace":   "staging",
        "difficulty":  "Medium",
        "description": "Adds a reference to a non-existent ConfigMap. Pods fail with CreateContainerConfigError. Agent uses list_configmaps to find the missing resource.",
        "inject":  lambda: add_missing_configmap_ref("checkoutservice", "staging"),
        "restore": lambda: remove_missing_configmap_ref("checkoutservice", "staging"),
        "wait_sec":    30,
        "alert_context": {
            "extra": "Checkout service pods failing to start. CreateContainerConfigError in pod status.",
        },
    },
    {
        "id":          "cpu_limit",
        "category":    "K8s API Faults",
        "name":        "CPU starvation — limit set to 5m",
        "service":     "currencyservice",
        "namespace":   "staging",
        "difficulty":  "Medium",
        "description": "Sets the CPU limit to 5 millicores — extreme throttling. Agent reads resource config, identifies the absurdly low limit, and increases it.",
        "inject":  lambda: patch_cpu_limit("currencyservice", "staging", "5m", "1m"),
        "restore": lambda: kubectl_rollback("currencyservice", "staging"),
        "wait_sec":    20,
        "alert_context": {
            "extra": "Currency service severely degraded. Extreme CPU throttling suspected.",
        },
    },
    {
        "id":          "node_cordoned",
        "category":    "K8s API Faults",
        "name":        "Node cordoned — pods stuck Pending",
        "service":     "recommendationservice",
        "namespace":   "staging",
        "difficulty":  "Medium",
        "description": "Cordons the node and triggers a rollout. New pods are stuck Pending — nothing to schedule on. Agent reads node status, detects Unschedulable=True, and uncordons.",
        "inject":  lambda: cordon_and_restart("recommendationservice", "staging"),
        "restore": uncordon_all,
        "wait_sec":    30,
        "alert_context": {
            "extra": "Recommendation service pods stuck in Pending state. Scheduling failure suspected.",
        },
    },
    {
        "id":          "network_policy",
        "category":    "K8s API Faults",
        "name":        "NetworkPolicy deny-all — service isolated",
        "service":     "productcatalogservice",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "Applies a deny-all ingress NetworkPolicy. All traffic to the service is blocked. Agent detects the policy and deletes it.",
        "inject":  lambda: apply_deny_all_network_policy("productcatalogservice", "staging"),
        "restore": lambda: delete_k8s_network_policy("productcatalogservice"),
        "wait_sec":    20,
        "alert_context": {
            "extra": "Product catalog service unreachable. Network policy misconfiguration suspected.",
        },
    },
    {
        "id":          "wrong_service_selector",
        "category":    "K8s API Faults",
        "name":        "Wrong service selector — endpoints empty",
        "service":     "shippingservice",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "Patches the K8s Service selector to a broken label — no pods match, all traffic drops. Agent uses get_service_endpoints to detect the mismatch and calls fix_service_selector.",
        "inject":  lambda: patch_service_selector_bad("shippingservice", "staging"),
        "restore": lambda: restore_service_selector("shippingservice", "staging"),
        "wait_sec":    15,
        "alert_context": {
            "extra": "Shipping service unreachable. All requests timing out — selector may be misconfigured.",
        },
    },
    {
        "id":          "init_container_crash",
        "category":    "K8s API Faults",
        "name":        "Init container crash — pod stuck in Init:CrashLoopBackOff",
        "service":     "emailservice",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "Injects a busybox init container that exits 1. Pod stuck in Init:CrashLoopBackOff. Agent reads init container config then fetches init container logs to diagnose.",
        "inject":  lambda: add_crashing_init_container("emailservice", "staging"),
        "restore": lambda: remove_crashing_init_container("emailservice", "staging"),
        "wait_sec":    30,
        "alert_context": {
            "extra": "Email service pods stuck initializing. Init:CrashLoopBackOff state observed.",
        },
    },
    {
        "id":          "wrong_image_runtime",
        "category":    "K8s API Faults",
        "name":        "Wrong runtime image — nginx instead of app",
        "service":     "adservice",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "Replaces the service image with nginx:latest — pulls fine but wrong app. Agent reads logs, sees nginx startup output, identifies the mismatch, and rolls back.",
        "inject":  lambda: set_wrong_runtime_image("adservice", "staging"),
        "restore": lambda: kubectl_rollback("adservice", "staging"),
        "wait_sec":    25,
        "alert_context": {
            "extra": "Ad service pods failing health checks. Image may have been incorrectly updated.",
        },
    },

    # ── Chaos Mesh faults — agent typically ESCALATES these ──────────────────
    {
        "id":          "network_partition",
        "category":    "Chaos Mesh Faults",
        "name":        "Network partition — cartservice isolated",
        "service":     "cartservice",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "Injects a full network partition via Chaos Mesh. No K8s-level fix exists — agent should investigate thoroughly and escalate with a clear diagnosis.",
        "inject":  lambda: apply_chaos_mesh(_NETWORK_PARTITION_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-network-partition", "NetworkChaos"),
        "wait_sec":    30,
        "alert_context": {
            "extra": "Cart service reporting connection failures. Complete network isolation suspected.",
        },
    },
    {
        "id":          "dns_failure",
        "category":    "Chaos Mesh Faults",
        "name":        "DNS failure — DNSChaos error injection",
        "service":     "recommendationservice",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "Injects DNS errors via Chaos Mesh DNSChaos. Service cannot resolve upstream names. Agent investigates DNS and connectivity, then escalates.",
        "inject":  lambda: apply_chaos_mesh(_DNS_FAILURE_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-dns-failure", "DNSChaos"),
        "wait_sec":    15,
        "alert_context": {
            "extra": "Recommendation service failing to reach upstream APIs. DNS resolution errors suspected.",
        },
    },
    {
        "id":          "network_latency",
        "category":    "Chaos Mesh Faults",
        "name":        "Network latency 500ms — productcatalogservice",
        "service":     "productcatalogservice",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "Injects 500ms network delay via Chaos Mesh. Pod looks healthy from K8s perspective — no K8s-visible fix. Agent escalates with the right diagnosis.",
        "inject":  lambda: apply_chaos_mesh(_NETWORK_LATENCY_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-network-latency", "NetworkChaos"),
        "wait_sec":    15,
        "alert_context": {
            "extra": "Product catalog service showing high latency. Network-level degradation suspected.",
        },
    },
    {
        "id":          "clock_skew",
        "category":    "Chaos Mesh Faults",
        "name":        "Clock skew +1h — TimeChaos on adservice",
        "service":     "adservice",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "Injects a +1h time offset via Chaos Mesh TimeChaos. JVM ignores it (uses its own clock). Agent finds no visible evidence and correctly escalates.",
        "inject":  lambda: apply_chaos_mesh(_CLOCK_SKEW_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-clock-skew", "TimeChaos"),
        "wait_sec":    10,
        "alert_context": {
            "extra": "Ad service showing potential timing anomalies. Clock skew suspected.",
        },
    },
    {
        "id":          "memory_pressure",
        "category":    "Chaos Mesh Faults",
        "name":        "Memory pressure — StressChaos 200MB workers",
        "service":     "cartservice",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "Injects memory stress workers via Chaos Mesh. May OOMKill the pod. Agent sees OOMKill signal and calls increase_memory — correct action even though root cause is external stress.",
        "inject":  lambda: apply_chaos_mesh(_MEMORY_PRESSURE_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-memory-pressure", "StressChaos"),
        "wait_sec":    20,
        "alert_context": {
            "extra": "Cart service memory usage spiking. OOM risk — pods may be evicted.",
        },
    },
    {
        "id":          "clock_skew_backward",
        "category":    "Chaos Mesh Faults",
        "name":        "Clock skew -1h — TimeChaos on paymentservice",
        "service":     "paymentservice",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "Injects a -1h time offset on paymentservice (Node.js). Unlike JVM, Node.js uses the kernel clock so the skew is detectable via get_pod_time. Agent investigates and escalates.",
        "inject":  lambda: apply_chaos_mesh(_CLOCK_SKEW_BACKWARD_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-clock-skew-backward", "TimeChaos"),
        "wait_sec":    10,
        "alert_context": {
            "extra": "Payment service showing timestamp anomalies. Token validation failures possible — clock skew suspected.",
        },
    },
    {
        "id":          "bandwidth_limit",
        "category":    "Chaos Mesh Faults",
        "name":        "Bandwidth limit 100kbps — frontend throttled",
        "service":     "frontend",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "Throttles frontend network to 100kbps via Chaos Mesh. Pod appears healthy — no K8s-visible fix. Agent finds no actionable K8s signal and escalates.",
        "inject":  lambda: apply_chaos_mesh(_BANDWIDTH_LIMIT_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-bandwidth-limit", "NetworkChaos"),
        "wait_sec":    15,
        "alert_context": {
            "extra": "Frontend serving pages extremely slowly. Bandwidth heavily throttled — network-level degradation.",
        },
    },
    {
        "id":          "packet_loss",
        "category":    "Chaos Mesh Faults",
        "name":        "Packet loss 50% — emailservice intermittent failures",
        "service":     "emailservice",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "Injects 50% packet loss on emailservice via Chaos Mesh. Intermittent failures not visible to K8s control plane. Agent investigates connectivity and escalates.",
        "inject":  lambda: apply_chaos_mesh(_PACKET_LOSS_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-packet-loss", "NetworkChaos"),
        "wait_sec":    15,
        "alert_context": {
            "extra": "Email service experiencing intermittent failures. 50% packet loss suspected on the network interface.",
        },
    },

    # ── Batch 6: Remaining unique fault types ─────────────────────────────────
    {
        "id":          "container_kill",
        "category":    "Chaos Mesh Faults",
        "name":        "Container kill — currencyservice (not pod restart)",
        "service":     "currencyservice",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "Kills the container process (not the pod) via Chaos Mesh. K8s restarts the container in-place. No K8s events generated — agent sees restarts but cold evidence trail. Demonstrates observability ceiling.",
        "inject":  lambda: apply_chaos_mesh(_CONTAINER_KILL_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-container-kill", "PodChaos"),
        "wait_sec":    12,
        "alert_context": {
            "extra": "Currency service container restarted unexpectedly. Container killed but pod remains — container runtime issue suspected.",
        },
    },
    {
        "id":          "pod_eviction",
        "category":    "K8s API Faults",
        "name":        "Pod eviction — productcatalogservice evicted via eviction API",
        "service":     "productcatalogservice",
        "namespace":   "staging",
        "difficulty":  "Medium",
        "description": "Force-evicts a running pod via the K8s eviction API. Distinct from pod deletion — generates an Evicted event. ReplicaSet reschedules automatically. Agent sees the eviction signal.",
        "inject":  lambda: inject_pod_eviction("productcatalogservice", "staging"),
        "restore": lambda: None,
        "wait_sec":    10,
        "alert_context": {
            "extra": "Product catalog service pod was evicted. Node may be under resource pressure — pod is rescheduling.",
        },
    },
    {
        "id":          "combined_cpu_memory_stress",
        "category":    "Chaos Mesh Faults",
        "name":        "Combined CPU+memory stress — adservice dual-axis StressChaos",
        "service":     "adservice",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "Injects simultaneous CPU (80%) and memory (150MB) stress workers via Chaos Mesh. Dual-axis resource pressure — harder to attribute than single-resource faults. Agent must reason across both dimensions.",
        "inject":  lambda: apply_chaos_mesh(_COMBINED_STRESS_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-combined-stress", "StressChaos"),
        "wait_sec":    20,
        "alert_context": {
            "extra": "Ad service degraded. Both CPU and memory spiking simultaneously — dual resource pressure.",
        },
    },
    {
        "id":          "dns_random_response",
        "category":    "Chaos Mesh Faults",
        "name":        "DNS random response — cartservice DNSChaos random answers",
        "service":     "cartservice",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "DNSChaos returns random/incorrect records instead of hard errors. Subtler than dns_failure — some requests succeed, making the pattern harder to diagnose. Agent must distinguish from flaky connectivity.",
        "inject":  lambda: apply_chaos_mesh(_DNS_RANDOM_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-dns-random", "DNSChaos"),
        "wait_sec":    15,
        "alert_context": {
            "extra": "Cart service intermittent failures. DNS returning random/incorrect responses — subtler than hard DNS failure.",
        },
    },
    {
        "id":          "packet_corrupt",
        "category":    "Chaos Mesh Faults",
        "name":        "Packet corruption 10% — shippingservice NetworkChaos",
        "service":     "shippingservice",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "Corrupts 10% of packets in transit via Chaos Mesh. Unlike packet loss, corrupted packets are delivered but cause checksum failures — distinct error signature in logs.",
        "inject":  lambda: apply_chaos_mesh(_PACKET_CORRUPT_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-packet-corrupt", "NetworkChaos"),
        "wait_sec":    15,
        "alert_context": {
            "extra": "Shipping service experiencing data errors. 10% of packets corrupted in transit — possible network hardware issue.",
        },
    },
    {
        "id":          "http_abort",
        "category":    "Chaos Mesh Faults",
        "name":        "HTTP abort — frontend connections aborted mid-request",
        "service":     "frontend",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "HTTPChaos aborts all responses at the HTTP layer. Users see connection reset — distinct from 500 (partial response) or timeout. Agent must read Prometheus error metrics to detect the pattern.",
        "inject":  lambda: apply_chaos_mesh(_HTTP_ABORT_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-http-abort", "HTTPChaos"),
        "wait_sec":    10,
        "alert_context": {
            "extra": "Frontend connections being aborted mid-request. Users seeing connection reset errors — distinct from HTTP 500.",
        },
    },
    {
        "id":          "http_delay",
        "category":    "Chaos Mesh Faults",
        "name":        "HTTP delay 3s — frontend slow responses",
        "service":     "frontend",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "HTTPChaos injects a 3s delay on all frontend responses. Pod is healthy from K8s perspective — no crash, no event. Agent must use Prometheus latency metrics to diagnose.",
        "inject":  lambda: apply_chaos_mesh(_HTTP_DELAY_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-http-delay", "HTTPChaos"),
        "wait_sec":    10,
        "alert_context": {
            "extra": "Frontend responding very slowly. All requests experiencing 3s artificial delay injected at HTTP response layer.",
        },
    },
    {
        "id":          "http_error_503",
        "category":    "Chaos Mesh Faults",
        "name":        "HTTP 503 — frontend Service Unavailable",
        "service":     "frontend",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "HTTPChaos returns 503 on all frontend responses. Agent must distinguish 503 (overload/upstream failure) from 500 (application error) — different remediation paths.",
        "inject":  lambda: apply_chaos_mesh(_HTTP_503_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-http-503", "HTTPChaos"),
        "wait_sec":    10,
        "alert_context": {
            "extra": "Frontend returning HTTP 503 Service Unavailable. Agent must distinguish from 500 — 503 implies overload or upstream failure.",
        },
    },
    {
        "id":          "http_body_corrupt",
        "category":    "Chaos Mesh Faults",
        "name":        "HTTP body corruption — frontend malformed JSON responses",
        "service":     "frontend",
        "namespace":   "staging",
        "difficulty":  "Hard",
        "description": "HTTPChaos replaces response body with a corrupted JSON payload. Pod is running and healthy — clients get responses but they are malformed. Tests agent's ability to diagnose data-layer faults.",
        "inject":  lambda: apply_chaos_mesh(_HTTP_BODY_CORRUPT_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-http-body-corrupt", "HTTPChaos"),
        "wait_sec":    10,
        "alert_context": {
            "extra": "Frontend serving malformed responses. Response body replaced with error JSON — clients reporting parse failures.",
        },
    },

    # ── Out-of-schema generalization ──────────────────────────────────────────
    {
        "id":          "resource_quota_exceeded",
        "category":    "Out-of-Schema",
        "name":        "Resource quota exceeded — namespace CPU quota exhausted",
        "service":     "recommendationservice",
        "namespace":   "staging",
        "difficulty":  "Expert",
        "description": "Creates a tight CPU ResourceQuota then triggers a rollout — new pods cannot be scheduled. ResourceQuota is NOT in the fault_type schema. Agent must reason from events and describe what it observed.",
        "inject":  lambda: inject_resource_quota("staging"),
        "restore": lambda: restore_resource_quota("staging"),
        "wait_sec":    40,
        "alert_context": {
            "extra": "Recommendation service pods cannot start after rollout. Namespace resource quota may be exhausted.",
        },
    },
    {
        "id":          "hpa_conflict",
        "category":    "Out-of-Schema",
        "name":        "HPA conflict — checkoutservice capped at maxReplicas=1",
        "service":     "checkoutservice",
        "namespace":   "staging",
        "difficulty":  "Expert",
        "description": "Creates an HPA with maxReplicas=1 then manually scales to 2. The HPA immediately fights back. HPA conflict is NOT in the fault_type schema — agent must observe the scaling fight and escalate.",
        "inject":  lambda: inject_hpa_conflict("checkoutservice", "staging"),
        "restore": lambda: restore_hpa_conflict("checkoutservice", "staging"),
        "wait_sec":    20,
        "alert_context": {
            "extra": "Checkout service unable to maintain desired replica count. HPA overriding manual scaling — conflict between HPA maxReplicas and deployment spec.",
        },
    },
    {
        "id":          "pdb_blocking",
        "category":    "Out-of-Schema",
        "name":        "PodDisruptionBudget blocking eviction — out-of-schema generalization",
        "service":     "paymentservice",
        "namespace":   "staging",
        "difficulty":  "Expert",
        "description": "Creates a PDB with minAvailable=1 then triggers a node drain. The drain is blocked indefinitely. PDB is NOT in the fault_type schema. Agent must identify the root cause purely from K8s events and escalate honestly.",
        "inject":  lambda: inject_blocking_pdb("paymentservice", "staging"),
        "restore": lambda: remove_blocking_pdb("paymentservice", "staging"),
        "wait_sec":    25,
        "alert_context": {
            "extra": "PaymentService maintenance operation blocked. Pod eviction repeatedly failing — a PodDisruptionBudget may be preventing the eviction from completing.",
        },
    },
]

SCENARIO_BY_ID = {s["id"]: s for s in SCENARIOS}

# ── Page config ────────────────────────────────────────────────────────────────

st.set_page_config(
    page_title="SafeKube Demo",
    page_icon="🛡️",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown("""
<style>
    .stApp { background-color: #0e1117; }
    .main-title { font-size: 2rem; font-weight: 700; color: #e2e8f0; margin-bottom: 0; }
    .sub-title  { font-size: 1rem; color: #64748b; margin-top: 0.2rem; margin-bottom: 1.5rem; }
    .phase-badge {
        display: inline-block; padding: 4px 14px; border-radius: 20px;
        font-size: 0.8rem; font-weight: 600; letter-spacing: 0.05em;
    }
    .phase-idle       { background: #1e293b; color: #64748b; }
    .phase-injected   { background: #7c2d12; color: #fed7aa; }
    .phase-running    { background: #1e3a5f; color: #93c5fd; }
    .phase-complete   { background: #14532d; color: #86efac; }
    .phase-escalated  { background: #713f12; color: #fde68a; }
    .tool-card {
        background: #1e293b; border-radius: 8px; padding: 12px 16px;
        margin-bottom: 8px; border-left: 3px solid #334155;
        font-family: monospace; font-size: 0.85rem;
    }
    .tool-card.write { border-left-color: #f59e0b; }
    .tool-card.read  { border-left-color: #3b82f6; }
    .tool-name { color: #e2e8f0; font-weight: 600; }
    .tool-args { color: #94a3b8; font-size: 0.78rem; margin-top: 2px; }
    .tool-result { color: #cbd5e1; font-size: 0.78rem; margin-top: 6px;
                   white-space: pre-wrap; max-height: 160px; overflow-y: auto; }
    .conf-badge {
        float: right; font-size: 0.72rem; font-weight: 700;
        padding: 2px 8px; border-radius: 10px;
        background: #f59e0b22; color: #fbbf24;
    }
    .result-box {
        border-radius: 10px; padding: 20px 24px; margin-top: 16px;
    }
    .result-success  { background: #14532d22; border: 1px solid #16a34a; }
    .result-escalate { background: #78350f22; border: 1px solid #d97706; }
    .result-noaction { background: #1e293b; border: 1px solid #475569; }
    .result-label { font-size: 1.4rem; font-weight: 700; }
    .result-success  .result-label { color: #4ade80; }
    .result-escalate .result-label { color: #fbbf24; }
    .result-noaction .result-label { color: #94a3b8; }
    .metric-row { display: flex; gap: 24px; margin-top: 12px; }
    .metric { text-align: center; }
    .metric-val { font-size: 1.6rem; font-weight: 700; color: #e2e8f0; }
    .metric-lbl { font-size: 0.72rem; color: #64748b; text-transform: uppercase; }
    .diff-easy   { color: #4ade80; font-size: 0.75rem; font-weight: 600; }
    .diff-medium { color: #fbbf24; font-size: 0.75rem; font-weight: 600; }
    .diff-hard   { color: #f87171; font-size: 0.75rem; font-weight: 600; }
    div[data-testid="stSidebarContent"] { background: #0f172a; }
</style>
""", unsafe_allow_html=True)

# ── Session state init ─────────────────────────────────────────────────────────

for key, default in [
    ("phase", "idle"),
    ("tool_calls", []),
    ("result", None),
    ("selected_id", SCENARIOS[0]["id"]),
    ("start_time", None),
    ("error", None),
]:
    if key not in st.session_state:
        st.session_state[key] = default

# ── Sidebar ────────────────────────────────────────────────────────────────────

with st.sidebar:
    st.markdown("### 🛡️ SafeKube")
    st.markdown("**AI-Powered Kubernetes Remediation**")
    st.divider()

    st.markdown("#### Select Fault Scenario")

    categories = {}
    for s in SCENARIOS:
        categories.setdefault(s["category"], []).append(s)

    for cat, items in categories.items():
        st.markdown(f"**{cat}**")
        for s in items:
            diff_class = f"diff-{s['difficulty'].lower()}"
            label = f"{s['name']}"
            if st.button(label, key=f"btn_{s['id']}",
                         use_container_width=True,
                         disabled=st.session_state.phase in ("injected", "running")):
                st.session_state.selected_id = s["id"]
                st.session_state.phase = "idle"
                st.session_state.tool_calls = []
                st.session_state.result = None
                st.session_state.error = None
                st.rerun()

    st.divider()

    selected = SCENARIO_BY_ID[st.session_state.selected_id]

    diff = selected["difficulty"]
    diff_color = {"Easy": "#4ade80", "Medium": "#fbbf24", "Hard": "#f87171", "Expert": "#a855f7"}.get(diff, "#64748b")
    st.markdown(f"**Selected:** {selected['name']}")
    st.markdown(f"<span style='color:{diff_color};font-weight:600'>● {diff}</span> &nbsp; "
                f"<span style='color:#64748b'>🎯 {selected['service']}</span>",
                unsafe_allow_html=True)
    st.caption(selected["description"])

    st.divider()

    can_run = st.session_state.phase in ("idle",)
    if st.button("Inject & Investigate", use_container_width=True,
                 type="primary", disabled=not can_run):
        st.session_state.phase = "injected"
        st.session_state.tool_calls = []
        st.session_state.result = None
        st.session_state.error = None
        st.session_state.start_time = time.time()
        st.rerun()

    if st.button("Reset Cluster", use_container_width=True,
                 disabled=st.session_state.phase == "running"):
        with st.spinner("Restoring cluster state..."):
            try:
                selected["restore"]()
            except Exception:
                pass
            uncordon_all()
        st.session_state.phase = "idle"
        st.session_state.tool_calls = []
        st.session_state.result = None
        st.session_state.error = None
        st.success("Cluster restored")
        time.sleep(1)
        st.rerun()

# ── Main area ──────────────────────────────────────────────────────────────────

st.markdown('<div class="main-title">SafeKube — Live Demo</div>', unsafe_allow_html=True)
st.markdown('<div class="sub-title">Autonomous Kubernetes Fault Remediation · Powered by o4-mini</div>',
            unsafe_allow_html=True)

cluster_ok, cluster_msg = _check_cluster()
if not cluster_ok:
    st.error(
        f"**Kubernetes cluster unreachable** — {cluster_msg}\n\n"
        "Run `kubectl cluster-info` to diagnose. If using kind, the cluster may need to be restarted:\n"
        "```\nkind create cluster --name safekube --config k8s/kind-cluster.yaml\n```"
    )
    st.stop()

phase = st.session_state.phase

phase_labels = {
    "idle":      ("phase-idle",     "⚪ Cluster Healthy"),
    "injected":  ("phase-injected", "🔴 Fault Injected"),
    "running":   ("phase-running",  "🔵 Agent Investigating"),
    "complete":  ("phase-complete", "🟢 Investigation Complete"),
    "escalated": ("phase-escalated","🟡 Escalated to On-Call"),
    "error":     ("phase-idle",     "❌ Error"),
}
cls, label = phase_labels.get(phase, ("phase-idle", "⚪ Idle"))
st.markdown(f'<span class="phase-badge {cls}">{label}</span>', unsafe_allow_html=True)

st.markdown(f"**Scenario:** {selected['name']}  &nbsp;|&nbsp;  "
            f"**Service:** `{selected['service']}`  &nbsp;|&nbsp;  "
            f"**Namespace:** `{selected['namespace']}`",
            unsafe_allow_html=True)

st.divider()

col_feed, col_result = st.columns([3, 2])

# ── Left: Live tool call feed ──────────────────────────────────────────────────

with col_feed:
    st.markdown("#### Agent Investigation Feed")
    feed_container = st.container()

    with feed_container:
        if not st.session_state.tool_calls and phase == "idle":
            st.markdown(
                "<div style='color:#475569;font-size:0.9rem;padding:20px 0'>"
                "Select a fault scenario and click <b>Inject &amp; Investigate</b> to begin."
                "</div>", unsafe_allow_html=True
            )

        for tc in st.session_state.tool_calls:
            render_tool_card(tc)

        if phase == "running":
            st.markdown(
                "<small style='color:#3b82f6'>⏳ Agent thinking...</small>",
                unsafe_allow_html=True,
            )

# ── Right: Result summary ──────────────────────────────────────────────────────

with col_result:
    st.markdown("#### Investigation Summary")

    result = st.session_state.result
    if result:
        outcome = result.get("outcome", "unknown")
        if outcome == "success":
            box_cls, icon, verdict = "result-success", "✅", "FIXED"
        elif outcome == "escalate":
            box_cls, icon, verdict = "result-escalate", "🚨", "ESCALATED"
        else:
            box_cls, icon, verdict = "result-noaction", "ℹ️", "NO ACTION"

        elapsed = time.time() - st.session_state.start_time if st.session_state.start_time else 0
        conf_pct = int((result.get("confidence") or 0) * 100)
        tools = result.get("tool_calls_made", 0)

        st.markdown(f"""
<div class="result-box {box_cls}">
    <div class="result-label">{icon} {verdict}</div>
    <div class="metric-row">
        <div class="metric">
            <div class="metric-val">{elapsed:.0f}s</div>
            <div class="metric-lbl">MTTR</div>
        </div>
        <div class="metric">
            <div class="metric-val">{conf_pct}%</div>
            <div class="metric-lbl">Confidence</div>
        </div>
        <div class="metric">
            <div class="metric-val">{tools}</div>
            <div class="metric-lbl">Tool Calls</div>
        </div>
    </div>
</div>
""", unsafe_allow_html=True)

        st.markdown("**Fault Type Diagnosed**")
        st.code(result.get("fault_type", "unknown"))

        st.markdown("**Action Taken**")
        st.code(result.get("action_taken", "none"))

        st.markdown("**Agent Reasoning**")
        st.markdown(
            f"<div style='background:#1e293b;border-radius:6px;padding:12px;"
            f"color:#cbd5e1;font-size:0.85rem;line-height:1.6'>"
            f"{result.get('reasoning', '')}</div>",
            unsafe_allow_html=True
        )

    elif phase == "injected":
        st.info("Fault injected. Agent starting investigation...")
    elif phase == "running":
        st.info("Investigation in progress...")
    elif st.session_state.error:
        st.error(f"Error: {st.session_state.error}")
    else:
        st.markdown(
            "<div style='color:#475569;font-size:0.9rem'>"
            "Results will appear here after the investigation completes."
            "</div>", unsafe_allow_html=True
        )

# ── Investigation runner ───────────────────────────────────────────────────────

if phase == "injected":
    # Step 1: inject the fault
    with st.spinner(f"Injecting fault: {selected['name']}..."):
        try:
            selected["inject"]()
        except Exception as e:
            st.session_state.error = str(e)
            st.session_state.phase = "error"
            st.rerun()

    # Step 2: wait for fault to settle
    wait = selected.get("wait_sec", 10)
    if wait > 0:
        progress = st.progress(0, text=f"Waiting {wait}s for fault to take effect...")
        for i in range(wait):
            time.sleep(1)
            progress.progress((i + 1) / wait, text=f"Waiting... {wait - i - 1}s remaining")
        progress.empty()

    st.session_state.phase = "running"
    st.rerun()

if phase == "running" and not st.session_state.result:
    # Step 3: run the agent in a thread, stream results via queue
    q = queue.Queue()
    result_box = {}

    def on_tool_call(info: dict):
        q.put(("tool", info))

    def run_agent():
        try:
            agent = LLMAgent()
            res = agent.investigate(
                selected["service"],
                selected["namespace"],
                alert_context=selected.get("alert_context"),
                verbose=False,
                stream_callback=on_tool_call,
            )
            result_box["result"] = res
        except Exception as e:
            result_box["error"] = str(e)
        finally:
            q.put(("done", None))

    t = threading.Thread(target=run_agent, daemon=True)
    t.start()

    # Drain the queue and update session state
    feed_placeholder = st.empty()
    while True:
        try:
            kind, data = q.get(timeout=120)
        except queue.Empty:
            st.session_state.error = "Agent timed out after 120s"
            st.session_state.phase = "error"
            st.rerun()
            break

        if kind == "done":
            break

        if kind == "tool":
            st.session_state.tool_calls.append(data)
            with feed_placeholder.container():
                for tc in st.session_state.tool_calls:
                    render_tool_card(tc)

    if "error" in result_box:
        st.session_state.error = result_box["error"]
        st.session_state.phase = "error"
    else:
        res = result_box.get("result", {})
        st.session_state.result = res
        outcome = res.get("outcome", "unknown")
        st.session_state.phase = "complete" if outcome == "success" else "escalated"

    t.join(timeout=5)
    st.rerun()
