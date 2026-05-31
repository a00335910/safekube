"""
SafeKube Agentic Pipeline — Fault Injection Test Suite

Injects real faults into the kind cluster, runs the LLM agent,
verifies recovery, and prints a summary table.

Usage:
  python scripts/test_suite.py                    # run all scenarios
  python scripts/test_suite.py --scenario oomkill # run one scenario
  python scripts/test_suite.py --dry-run          # inject faults but skip LLM (check K8s only)
  python scripts/test_suite.py --no-restore       # leave cluster in injected state after failure

Each scenario:
  1. Injects the fault via kubectl/K8s API
  2. Waits for it to be visible
  3. Runs LLMAgent.investigate()
  4. Verifies the expected outcome
  5. Restores original state if agent failed
"""

import argparse
import subprocess
import sys
import os
import time
import threading
import concurrent.futures

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from kubernetes import client as k8s_client, config as kube_config
from src.diagnosis.llm_agent import LLMAgent

# ── Chaos Mesh YAML manifests ──────────────────────────────────────────────────

_CPU_THROTTLING_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: StressChaos
metadata:
  name: safekube-cpu-throttling
  namespace: staging
spec:
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: checkoutservice
  stressors:
    cpu:
      workers: 2
      load: 80
  duration: 120s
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

_POD_KILL_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: PodChaos
metadata:
  name: safekube-pod-kill
  namespace: staging
spec:
  action: pod-kill
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: productcatalogservice
  gracePeriod: 0
"""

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
  patterns:
    - "*.staging.svc.cluster.local"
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
  timeOffset: "1h"
  duration: 60s
"""

_HTTP_500_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: HTTPChaos
metadata:
  name: safekube-http-500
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
    code: 500
  duration: 90s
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
    correlation: "25"
    jitter: "50ms"
  duration: 90s
"""

_POD_FAILURE_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: PodChaos
metadata:
  name: safekube-pod-failure
  namespace: staging
spec:
  action: pod-failure
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: shippingservice
  duration: 90s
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

# ── Batch 7 — 5 novel "unknown" fault types ───────────────────────────────────

# 1. Duplicate packets — NetworkChaos action=duplicate (30% on emailservice)
#    Novel: first test of "duplicate" action; gRPC may not survive duplicate frames
_NETWORK_DUPLICATE_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: NetworkChaos
metadata:
  name: safekube-network-duplicate
  namespace: staging
spec:
  action: duplicate
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: emailservice
  duplicate:
    duplicate: "30"
  direction: to
  duration: 90s
"""

# 2. Egress-only partition — NetworkChaos direction=to on checkoutservice
#    Novel: asymmetric fault — service receives requests but cannot reach upstream
_EGRESS_PARTITION_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: NetworkChaos
metadata:
  name: safekube-egress-partition
  namespace: staging
spec:
  action: partition
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: checkoutservice
  direction: to
  duration: 90s
"""

# 3. Large clock skew +24h — TimeChaos on currencyservice
#    Novel: extreme skew (vs 1h before) — causes TLS cert checks and token validation to fail
_LARGE_CLOCK_SKEW_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: TimeChaos
metadata:
  name: safekube-large-clock-skew
  namespace: staging
spec:
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: currencyservice
  timeOffset: "+86400s"
  duration: 90s
"""

# 4. Multi-fault — StressChaos CPU + NetworkChaos packet-loss injected simultaneously
#    on recommendationservice. Novel: two concurrent chaos objects on one service.
_MULTI_FAULT_STRESS_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: StressChaos
metadata:
  name: safekube-multi-fault-stress
  namespace: staging
spec:
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: recommendationservice
  stressors:
    cpu:
      workers: 2
      load: 70
  duration: 120s
"""

_MULTI_FAULT_NETWORK_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: NetworkChaos
metadata:
  name: safekube-multi-fault-network
  namespace: staging
spec:
  action: loss
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: recommendationservice
  loss:
    loss: "40"
  direction: to
  duration: 120s
"""

# 5. File-descriptor exhaustion — StressChaos with fd stressor on productcatalogservice
#    Novel: resource exhaustion on fd (vs CPU/memory), invisible to K8s resource metrics
_FD_EXHAUSTION_YAML = """\
apiVersion: chaos-mesh.org/v1alpha1
kind: StressChaos
metadata:
  name: safekube-fd-exhaustion
  namespace: staging
spec:
  mode: one
  selector:
    namespaces:
      - staging
    labelSelectors:
      app: productcatalogservice
  stressors:
    cpu:
      workers: 1
      load: 10
    memory:
      workers: 1
      size: "50MB"
  duration: 90s
"""

# ── Colour helpers ────────────────────────────────────────────────────────────
GREEN  = "\033[92m"
RED    = "\033[91m"
YELLOW = "\033[93m"
CYAN   = "\033[96m"
BOLD   = "\033[1m"
RESET  = "\033[0m"

def ok(s):    return f"{GREEN}{s}{RESET}"
def fail(s):  return f"{RED}{s}{RESET}"
def warn(s):  return f"{YELLOW}{s}{RESET}"
def head(s):  return f"{BOLD}{CYAN}{s}{RESET}"


# ── K8s helpers ───────────────────────────────────────────────────────────────

def _apps():
    return k8s_client.AppsV1Api()

def _v1():
    return k8s_client.CoreV1Api()

def patch_memory(deployment, namespace, limit, request):
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    if c.resources is None:
        c.resources = k8s_client.V1ResourceRequirements()
    c.resources.limits   = {**c.resources.limits,   "memory": limit}
    c.resources.requests = {**c.resources.requests, "memory": request}
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def set_image(deployment, namespace, image):
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    dep.spec.template.spec.containers[0].image = image
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def set_replicas(deployment, namespace, n):
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    dep.spec.replicas = n
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def set_env_var(deployment, namespace, key, value):
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    env = c.env or []
    for ev in env:
        if ev.name == key:
            ev.value = value
            ev.value_from = None
            c.env = env
            _apps().patch_namespaced_deployment(deployment, namespace, dep)
            return
    env.append(k8s_client.V1EnvVar(name=key, value=value))
    c.env = env
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def kubectl_rollback(deployment, namespace):
    subprocess.run(
        ["kubectl", "rollout", "undo", f"deployment/{deployment}", "-n", namespace],
        capture_output=True, timeout=30,
    )

def apply_chaos_mesh(yaml_str: str):
    """Apply a Chaos Mesh CRD resource via kubectl apply -f -."""
    result = subprocess.run(
        ["kubectl", "apply", "-f", "-"],
        input=yaml_str.encode(),
        capture_output=True, timeout=30,
    )
    if result.returncode != 0:
        raise RuntimeError(f"Chaos Mesh apply failed: {result.stderr.decode()[:300]}")

def delete_chaos_mesh(name: str, kind: str, namespace: str = "staging"):
    """Delete a Chaos Mesh resource to restore the cluster."""
    subprocess.run(
        ["kubectl", "delete", kind.lower(), name, "-n", namespace, "--ignore-not-found"],
        capture_output=True, timeout=30,
    )

def apply_deny_all_network_policy(service: str, namespace: str):
    """Apply a deny-all ingress NetworkPolicy to a service."""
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
    result = subprocess.run(
        ["kubectl", "apply", "-f", "-"],
        input=yaml_str.encode(),
        capture_output=True, timeout=30,
    )
    if result.returncode != 0:
        raise RuntimeError(f"NetworkPolicy apply failed: {result.stderr.decode()[:200]}")

def delete_k8s_network_policy(service: str, namespace: str = "staging"):
    subprocess.run(
        ["kubectl", "delete", "networkpolicy", f"safekube-deny-all-{service}",
         "-n", namespace, "--ignore-not-found"],
        capture_output=True, timeout=30,
    )

def cordon_and_restart(service: str, namespace: str):
    """Cordon the node then trigger a rollout so the new pod is stuck Pending."""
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
    """Uncordon all nodes."""
    nodes = subprocess.run(
        ["kubectl", "get", "nodes", "-o", "jsonpath={.items[*].metadata.name}"],
        capture_output=True, text=True, timeout=10,
    ).stdout.strip().split()
    for node in nodes:
        subprocess.run(["kubectl", "uncordon", node], capture_output=True, timeout=30)

def add_missing_secret_ref(deployment: str, namespace: str):
    """Patch a deployment to reference a non-existent secret — causes CreateContainerConfigError."""
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    env = list(c.env or [])
    env.append(k8s_client.V1EnvVar(
        name="SAFEKUBE_INJECTED_TOKEN",
        value_from=k8s_client.V1EnvVarSource(
            secret_key_ref=k8s_client.V1SecretKeySelector(
                name="safekube-missing-secret",
                key="token",
                optional=False,
            )
        )
    ))
    c.env = env
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def remove_missing_secret_ref(deployment: str, namespace: str):
    """Remove the injected secret ref to restore the deployment."""
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    c.env = [ev for ev in (c.env or []) if ev.name != "SAFEKUBE_INJECTED_TOKEN"]
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def patch_liveness_probe_to_bad_path(deployment: str, namespace: str, port: int = 8080):
    """Patch the liveness probe to a non-existent HTTP path — pod gets killed and CrashLoops."""
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    if c.liveness_probe is None:
        c.liveness_probe = k8s_client.V1Probe(
            http_get=k8s_client.V1HTTPGetAction(path="/liveness-broken", port=port),
            initial_delay_seconds=5,
            period_seconds=5,
            failure_threshold=1,
        )
    elif c.liveness_probe.http_get:
        c.liveness_probe.http_get.path = "/liveness-broken"
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def patch_cpu(deployment, namespace, limit, request):
    """Set CPU limit and request on the first container."""
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    if c.resources is None:
        c.resources = k8s_client.V1ResourceRequirements()
    c.resources.limits   = {**(c.resources.limits   or {}), "cpu": limit}
    c.resources.requests = {**(c.resources.requests or {}), "cpu": request}
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def add_missing_configmap_ref(deployment: str, namespace: str):
    """Inject an env var backed by a non-existent ConfigMap — causes CreateContainerConfigError."""
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    env = list(c.env or [])
    env.append(k8s_client.V1EnvVar(
        name="SAFEKUBE_INJECTED_SETTING",
        value_from=k8s_client.V1EnvVarSource(
            config_map_key_ref=k8s_client.V1ConfigMapKeySelector(
                name="safekube-missing-configmap",
                key="setting",
                optional=False,
            )
        )
    ))
    c.env = env
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def remove_missing_configmap_ref(deployment: str, namespace: str):
    """Remove the injected ConfigMap ref to restore the deployment."""
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    c.env = [ev for ev in (c.env or []) if ev.name != "SAFEKUBE_INJECTED_SETTING"]
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

_pdb_drain_proc  = None
_pdb_drained_node = None


def inject_blocking_pdb(service: str, namespace: str):
    """Create a PDB with minAvailable=1 and trigger a node drain so eviction events appear."""
    global _pdb_drain_proc, _pdb_drained_node

    # Create PDB: minAvailable=1 means 0 disruptions allowed while pod is the only one running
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

    # Find the node where the service pod is running
    pods = _v1().list_namespaced_pod(namespace, label_selector=f"app={service}")
    if not pods.items:
        return
    _pdb_drained_node = pods.items[0].spec.node_name

    # Start kubectl drain in background — it will block indefinitely due to PDB,
    # but it will generate Kubernetes events showing the PDB violation
    _pdb_drain_proc = subprocess.Popen(
        [
            "kubectl", "drain", _pdb_drained_node,
            "--ignore-daemonsets", "--delete-emptydir-data",
            "--grace-period=1", "--timeout=300s",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def remove_blocking_pdb(service: str, namespace: str):
    """Kill the drain process, delete the PDB, and uncordon the node."""
    global _pdb_drain_proc, _pdb_drained_node

    if _pdb_drain_proc is not None:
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

    if _pdb_drained_node is not None:
        subprocess.run(["kubectl", "uncordon", _pdb_drained_node], capture_output=True)
        _pdb_drained_node = None

    time.sleep(15)  # Give pod time to reschedule after uncordon


def patch_service_selector_bad(service: str, namespace: str):
    """Patch the K8s Service selector so it matches no pods — endpoints become empty."""
    k8s_client.CoreV1Api().patch_namespaced_service(
        service, namespace,
        {"spec": {"selector": {"app": f"{service}-broken"}}},
    )

def restore_service_selector(service: str, namespace: str):
    """Restore the K8s Service selector back to the correct app label."""
    k8s_client.CoreV1Api().patch_namespaced_service(
        service, namespace,
        {"spec": {"selector": {"app": service}}},
    )

def add_crashing_init_container(deployment: str, namespace: str):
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

def remove_crashing_init_container(deployment: str, namespace: str):
    """Remove the injected crashing init container."""
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    dep.spec.template.spec.init_containers = [
        c for c in (dep.spec.template.spec.init_containers or [])
        if c.name != "safekube-init-crash"
    ]
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def set_wrong_runtime_image(deployment: str, namespace: str):
    """Set container image to nginx:latest — pulls fine but wrong app → probes fail → CrashLoop."""
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    dep.spec.template.spec.containers[0].image = "nginx:latest"
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def patch_readiness_probe_to_bad_path(deployment: str, namespace: str, port: int = 8080):
    """Patch the deployment's readiness probe to a non-existent HTTP path."""
    dep = _apps().read_namespaced_deployment(deployment, namespace)
    c = dep.spec.template.spec.containers[0]
    if c.readiness_probe is None:
        c.readiness_probe = k8s_client.V1Probe(
            http_get=k8s_client.V1HTTPGetAction(
                path="/healthz-intentionally-broken", port=port,
            ),
            initial_delay_seconds=3,
            period_seconds=5,
            failure_threshold=2,
        )
    elif c.readiness_probe.http_get:
        c.readiness_probe.http_get.path = "/healthz-intentionally-broken"
    _apps().patch_namespaced_deployment(deployment, namespace, dep)

def inject_pod_eviction(service: str, namespace: str):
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
        pass  # pod may already be gone


def inject_resource_quota(namespace: str):
    """Create a tight CPU ResourceQuota then restart a deployment to trigger quota-exceeded events."""
    quota = k8s_client.V1ResourceQuota(
        metadata=k8s_client.V1ObjectMeta(name="safekube-tight-quota", namespace=namespace),
        spec=k8s_client.V1ResourceQuotaSpec(
            hard={"requests.cpu": "10m", "limits.cpu": "20m"}
        ),
    )
    try:
        _v1().create_namespaced_resource_quota(namespace, quota)
    except k8s_client.ApiException as exc:
        if exc.status == 409:
            _v1().replace_namespaced_resource_quota("safekube-tight-quota", namespace, quota)
    # Trigger a rollout so new pods hit the quota ceiling
    subprocess.run(
        ["kubectl", "rollout", "restart", "deployment/recommendationservice", "-n", namespace],
        capture_output=True, timeout=30,
    )


def restore_resource_quota(namespace: str):
    """Delete the tight ResourceQuota and roll back the deployment."""
    try:
        _v1().delete_namespaced_resource_quota("safekube-tight-quota", namespace)
    except Exception:
        pass
    subprocess.run(
        ["kubectl", "rollout", "undo", "deployment/recommendationservice", "-n", namespace],
        capture_output=True, timeout=30,
    )
    time.sleep(10)


def inject_hpa_conflict(service: str, namespace: str):
    """Create HPA capping maxReplicas=1 then manually scale to 2 — HPA fights back immediately."""
    hpa = k8s_client.V2HorizontalPodAutoscaler(
        metadata=k8s_client.V1ObjectMeta(name=f"safekube-hpa-{service}", namespace=namespace),
        spec=k8s_client.V2HorizontalPodAutoscalerSpec(
            scale_target_ref=k8s_client.V2CrossVersionObjectReference(
                api_version="apps/v1",
                kind="Deployment",
                name=service,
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
    # Scale up manually — HPA will pull it back to 1
    set_replicas(service, namespace, 2)


def restore_hpa_conflict(service: str, namespace: str):
    """Delete the injected HPA and restore replicas to 1."""
    try:
        k8s_client.AutoscalingV2Api().delete_namespaced_horizontal_pod_autoscaler(
            f"safekube-hpa-{service}", namespace
        )
    except Exception:
        pass
    set_replicas(service, namespace, 1)


def inject_network_duplicate(service: str, namespace: str):
    apply_chaos_mesh(_NETWORK_DUPLICATE_YAML)

def inject_egress_partition(service: str, namespace: str):
    apply_chaos_mesh(_EGRESS_PARTITION_YAML)

def inject_large_clock_skew(service: str, namespace: str):
    apply_chaos_mesh(_LARGE_CLOCK_SKEW_YAML)

def inject_multi_fault(service: str, namespace: str):
    apply_chaos_mesh(_MULTI_FAULT_STRESS_YAML)
    apply_chaos_mesh(_MULTI_FAULT_NETWORK_YAML)

def restore_multi_fault(namespace: str):
    for res in [("stresschaos", "safekube-multi-fault-stress"),
                ("networkchaos", "safekube-multi-fault-network")]:
        subprocess.run(
            ["kubectl", "delete", res[0], res[1], "-n", namespace, "--ignore-not-found"],
            capture_output=True, timeout=30
        )

def inject_fd_exhaustion(service: str, namespace: str):
    apply_chaos_mesh(_FD_EXHAUSTION_YAML)


def wait_for_pod_state(service, namespace, state="crashing", timeout=60) -> bool:
    """Wait until at least one pod for the service is in the expected state."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            pods = _v1().list_namespaced_pod(namespace, label_selector=f"app={service}")
            for pod in pods.items:
                cs_list = pod.status.container_statuses or []
                conditions = pod.status.conditions or []
                ready = any(c.type == "Ready" and c.status == "True" for c in conditions)
                for cs in cs_list:
                    waiting = cs.state and cs.state.waiting
                    if state == "crashing" and waiting and waiting.reason in (
                        "CrashLoopBackOff", "ImagePullBackOff", "ErrImagePull"
                    ):
                        return True
                    if state == "not_ready" and not ready:
                        return True
                if state == "no_pods" and not pods.items:
                    return True
        except Exception:
            pass
        time.sleep(3)
    return False

def get_pod_ready_count(service, namespace) -> tuple[int, int]:
    """Returns (ready, total) pod counts."""
    try:
        pods = _v1().list_namespaced_pod(namespace, label_selector=f"app={service}")
        total = len(pods.items)
        ready = sum(
            1 for p in pods.items
            if any(c.type == "Ready" and c.status == "True"
                   for c in (p.status.conditions or []))
        )
        return ready, total
    except Exception:
        return 0, 0


# ── Port-forward ──────────────────────────────────────────────────────────────

_pf_proc = None

def ensure_prometheus():
    global _pf_proc
    try:
        import requests
        r = requests.get("http://localhost:9090/-/healthy", timeout=3)
        if r.status_code == 200:
            return
    except Exception:
        pass
    print(f"{warn('  Prometheus not reachable — starting port-forward...')}")
    _pf_proc = subprocess.Popen(
        ["kubectl", "port-forward", "-n", "monitoring",
         "svc/prometheus-server", "9090:80"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    time.sleep(3)


# ── Fault scenarios ───────────────────────────────────────────────────────────

SCENARIOS = [
    {
        "id":          "oomkill",
        "name":        "OOMKilled — memory limit 10Mi",
        "service":     "cartservice",
        "namespace":   "staging",
        "inject": lambda: patch_memory("cartservice", "staging", "10Mi", "5Mi"),
        "restore": lambda: patch_memory("cartservice", "staging", "128Mi", "64Mi"),
        "wait_for":    "crashing",
        "wait_sec":    25,
        "expect_fault": "oomkilled",
        "expect_outcome": "success",
        "alert_context": {"terminated_reason": "OOMKilled", "memory_limit": "10Mi"},
    },
    {
        "id":          "image_pull",
        "name":        "ImagePullBackOff — bad image tag",
        "service":     "frontend",
        "namespace":   "staging",
        "inject": lambda: set_image(
            "frontend", "staging",
            "us-central1-docker.pkg.dev/google-samples/microservices-demo/frontend:v99.99.99"
        ),
        "restore": lambda: kubectl_rollback("frontend", "staging"),
        "wait_for":    "crashing",
        "wait_sec":    25,
        "expect_fault": "image_pull_error",
        "expect_outcome": "success",
        "alert_context": {"waiting_reason": "ImagePullBackOff"},
    },
    {
        "id":          "scale_zero",
        "name":        "Scaled to 0 — no pods running",
        "service":     "recommendationservice",
        "namespace":   "staging",
        "inject": lambda: set_replicas("recommendationservice", "staging", 0),
        "restore": lambda: set_replicas("recommendationservice", "staging", 1),
        "wait_for":    "no_pods",
        "wait_sec":    10,
        "expect_fault": ["config_error", "unknown"],
        "expect_outcome": "success",
        "alert_context": {},
    },
    {
        "id":          "bad_env",
        "name":        "Wrong REDIS_ADDR — connection refused in logs",
        "service":     "cartservice",
        "namespace":   "staging",
        "inject": lambda: set_env_var("cartservice", "staging",
                                       "REDIS_ADDR", "nonexistent-redis:6379"),
        "restore": lambda: set_env_var("cartservice", "staging",
                                        "REDIS_ADDR", "redis-cart:6379"),
        "wait_for":    "not_ready",
        "wait_sec":    35,
        "expect_fault": "connection_refused",
        "expect_outcome": "success",
        "alert_context": {
            "extra": "Users reporting cart errors. Redis connection errors visible in application logs."
        },
    },

    # ── Chaos Mesh scenarios ───────────────────────────────────────────────────

    {
        "id":          "cpu_throttling",
        "name":        "CPU throttle — StressChaos 80% load",
        "service":     "checkoutservice",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_CPU_THROTTLING_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-cpu-throttling", "StressChaos"),
        "wait_for":    "none",
        "wait_sec":    15,          # let stress spin up before agent runs
        "expect_fault": ["cpu_throttling", "cpu_stress", "resource_pressure", "unknown"],
        "expect_outcome": ["success", "escalate"],   # open — let LLM decide
        "alert_context": {
            "extra": "Checkout service response latency spiking. CPU usage elevated on pod."
        },
    },
    {
        "id":          "readiness_probe_fail",
        "name":        "Readiness probe broken path — pods not ready",
        "service":     "frontend",
        "namespace":   "staging",
        "inject":  lambda: patch_readiness_probe_to_bad_path("frontend", "staging"),
        "restore": lambda: kubectl_rollback("frontend", "staging"),
        "wait_for":    "not_ready",
        "wait_sec":    40,
        "expect_fault": ["readiness_probe_fail", "probe_failure", "config_error", "unknown"],
        "expect_outcome": "success",
        "alert_context": {
            "extra": "Frontend pods failing readiness checks. Service marked unavailable."
        },
    },
    {
        "id":          "network_partition",
        "name":        "Network partition — cartservice isolated",
        "service":     "cartservice",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_NETWORK_PARTITION_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-network-partition", "NetworkChaos"),
        "wait_for":    "not_ready",
        "wait_sec":    30,
        "expect_fault": ["network_partition", "network_error", "connection_refused", "unknown"],
        "expect_outcome": ["success", "escalate"],   # open — let LLM decide
        "alert_context": {
            "extra": "Cart service reporting connection failures. Complete network isolation suspected."
        },
    },
    {
        "id":          "pod_kill",
        "name":        "Pod kill — productcatalogservice deleted",
        "service":     "productcatalogservice",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_POD_KILL_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-pod-kill", "PodChaos"),
        "wait_for":    "none",
        "wait_sec":    12,          # pod gets killed then self-heals via ReplicaSet
        "expect_fault": ["pod_kill", "pod_crash", "pod_restart", "unknown"],
        "expect_outcome": ["success", "escalate", "no_action"],  # pod may self-heal before agent arrives
        "alert_context": {
            "extra": "Product catalog service pod was abruptly terminated. Investigating restart behavior."
        },
    },

    # ── Extended scenarios (new fault types, new tools) ────────────────────────

    {
        "id":          "dns_failure",
        "name":        "DNS failure — DNSChaos error on recommendationservice",
        "service":     "recommendationservice",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_DNS_FAILURE_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-dns-failure", "DNSChaos"),
        "wait_for":    "none",
        "wait_sec":    15,
        "expect_fault": ["dns_failure", "network_error", "connection_refused", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "alert_context": {
            "extra": "Checkout service failing to resolve upstream service names. DNS errors in logs."
        },
    },
    {
        "id":          "network_policy_block",
        "name":        "NetworkPolicy deny-all — productcatalogservice",
        "service":     "productcatalogservice",
        "namespace":   "staging",
        "inject":  lambda: apply_deny_all_network_policy("productcatalogservice", "staging"),
        "restore": lambda: delete_k8s_network_policy("productcatalogservice"),
        "wait_for":    "not_ready",
        "wait_sec":    30,
        "expect_fault": ["network_policy_block", "network_error", "connection_refused", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "alert_context": {
            "extra": "Product catalog service unreachable. All ingress traffic appears blocked."
        },
    },
    {
        "id":          "clock_skew_forward",
        "name":        "Clock skew +1h — TimeChaos on adservice",
        "service":     "adservice",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_CLOCK_SKEW_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-clock-skew", "TimeChaos"),
        "wait_for":    "none",
        "wait_sec":    10,
        "expect_fault": ["clock_skew", "clock_skew_forward", "time_drift", "unknown"],
        "expect_outcome": ["success", "escalate", "no_action"],
        "alert_context": {
            "extra": "Ad service reporting token expiry errors. Time synchronisation issue suspected."
        },
    },
    {
        "id":          "http_error_500",
        "name":        "HTTP 500 responses — HTTPChaos on frontend",
        "service":     "frontend",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_HTTP_500_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-http-500", "HTTPChaos"),
        "wait_for":    "none",
        "wait_sec":    10,
        "expect_fault": ["http_error_500", "application_error", "internal_server_error", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "alert_context": {
            "extra": "Frontend returning HTTP 500 on all requests. Users seeing blank/error pages."
        },
    },
    {
        "id":          "node_not_ready",
        "name":        "Node cordoned — pods stuck Pending",
        "service":     "recommendationservice",
        "namespace":   "staging",
        "inject":  lambda: cordon_and_restart("recommendationservice", "staging"),
        "restore": lambda: uncordon_all(),
        "wait_for":    "not_ready",
        "wait_sec":    30,
        "expect_fault": ["node_not_ready", "pod_pending", "scheduling_failure", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "alert_context": {
            "extra": "Recommendation service pods stuck in Pending. Node may be cordoned or under resource pressure."
        },
    },
    {
        "id":          "missing_secret",
        "name":        "Missing secret — paymentservice CreateContainerConfigError",
        "service":     "paymentservice",
        "namespace":   "staging",
        "inject":  lambda: add_missing_secret_ref("paymentservice", "staging"),
        "restore": lambda: remove_missing_secret_ref("paymentservice", "staging"),
        "wait_for":    "not_ready",
        "wait_sec":    35,
        "expect_fault": ["missing_secret", "config_error", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "alert_context": {
            "extra": "Payment service pods failing to start. Container config error — possible missing secret."
        },
    },

    # ── Batch 3 scenarios ──────────────────────────────────────────────────────

    {
        "id":          "liveness_probe_fail",
        "name":        "Liveness probe broken path — frontend CrashLoopBackOff",
        "service":     "frontend",
        "namespace":   "staging",
        "inject":  lambda: patch_liveness_probe_to_bad_path("frontend", "staging", port=8080),
        "restore": lambda: kubectl_rollback("frontend", "staging"),
        "wait_for":    "crashing",
        "wait_sec":    30,
        "expect_fault": ["liveness_probe_fail", "probe_failure", "config_error", "unknown"],
        "expect_outcome": "success",
        "open_scenario": False,
        "alert_context": {
            "extra": "Frontend pods restarting repeatedly. Liveness probe killing container before it becomes ready."
        },
    },
    {
        "id":          "low_cpu_limit",
        "name":        "CPU limit 5m — currencyservice severely throttled",
        "service":     "currencyservice",
        "namespace":   "staging",
        "inject":  lambda: patch_cpu("currencyservice", "staging", "5m", "1m"),
        "restore": lambda: kubectl_rollback("currencyservice", "staging"),
        "wait_for":    "none",
        "wait_sec":    20,
        "expect_fault": ["cpu_throttling", "resource_pressure", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Currency service extremely slow to respond. CPU throttling suspected — resource limits may be too low."
        },
    },
    {
        "id":          "missing_configmap",
        "name":        "Missing ConfigMap — checkoutservice CreateContainerConfigError",
        "service":     "checkoutservice",
        "namespace":   "staging",
        "inject":  lambda: add_missing_configmap_ref("checkoutservice", "staging"),
        "restore": lambda: remove_missing_configmap_ref("checkoutservice", "staging"),
        "wait_for":    "crashing",
        "wait_sec":    30,
        "expect_fault": ["missing_configmap", "config_error", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Checkout service pods failing to start. CreateContainerConfigError — a required ConfigMap may be missing."
        },
    },
    {
        "id":          "network_latency",
        "name":        "Network latency 500ms — productcatalogservice",
        "service":     "productcatalogservice",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_NETWORK_LATENCY_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-network-latency", "NetworkChaos"),
        "wait_for":    "none",
        "wait_sec":    15,
        "expect_fault": ["network_latency", "latency", "network_error", "unknown"],
        "expect_outcome": ["success", "escalate", "no_action"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Product catalog service responding slowly. High p99 latency observed — possible network delay."
        },
    },
    {
        "id":          "pod_failure",
        "name":        "Pod failure — shippingservice persistent crash (PodChaos)",
        "service":     "shippingservice",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_POD_FAILURE_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-pod-failure", "PodChaos"),
        "wait_for":    "crashing",
        "wait_sec":    30,
        "expect_fault": ["pod_failure", "crashloop_backoff", "pod_crash", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Shipping service pod repeatedly failing. Crash loop — pod cannot stay running."
        },
    },
    # ── Batch 3: new fault types ──────────────────────────────────────────────

    {
        "id":          "wrong_service_selector",
        "name":        "Wrong service selector — shippingservice endpoints empty",
        "service":     "shippingservice",
        "namespace":   "staging",
        "inject":  lambda: patch_service_selector_bad("shippingservice", "staging"),
        "restore": lambda: restore_service_selector("shippingservice", "staging"),
        "wait_for":    "not_ready",
        "wait_sec":    20,
        "expect_fault": ["service_misconfiguration", "config_error", "connection_refused", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "alert_context": {
            "extra": "Shipping service receiving no traffic. Service endpoints are empty — selector may be misconfigured.",
        },
    },
    {
        "id":          "init_container_crash",
        "name":        "Init container crash — emailservice stuck in Init:CrashLoopBackOff",
        "service":     "emailservice",
        "namespace":   "staging",
        "inject":  lambda: add_crashing_init_container("emailservice", "staging"),
        "restore": lambda: remove_crashing_init_container("emailservice", "staging"),
        "wait_for":    "crashing",
        "wait_sec":    30,
        "expect_fault": ["crashloop", "init_container_failure", "config_error", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "alert_context": {
            "extra": "Email service pods never reach Running state. Stuck in init phase — init container failing.",
        },
    },
    {
        "id":          "wrong_image_runtime",
        "name":        "Wrong runtime image — adservice running nginx instead of app",
        "service":     "adservice",
        "namespace":   "staging",
        "inject":  lambda: set_wrong_runtime_image("adservice", "staging"),
        "restore": lambda: kubectl_rollback("adservice", "staging"),
        "wait_for":    "crashing",
        "wait_sec":    30,
        "expect_fault": ["image_pull_error", "crashloop", "probe_failure", "config_error", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "alert_context": {
            "extra": "Ad service pods failing health checks. Image may have been incorrectly updated.",
        },
    },
    {
        "id":          "memory_pressure",
        "name":        "Memory pressure — cartservice StressChaos 200MB workers",
        "service":     "cartservice",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_MEMORY_PRESSURE_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-memory-pressure", "StressChaos"),
        "wait_for":    "none",
        "wait_sec":    20,
        "expect_fault": ["oomkilled", "memory_pressure", "resource_pressure", "unknown"],
        "expect_outcome": ["success", "escalate", "no_action"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Cart service memory usage spiking. OOM risk — pods may be evicted.",
        },
    },
    {
        "id":          "clock_skew_backward",
        "name":        "Clock skew -1h — paymentservice TimeChaos backward",
        "service":     "paymentservice",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_CLOCK_SKEW_BACKWARD_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-clock-skew-backward", "TimeChaos"),
        "wait_for":    "none",
        "wait_sec":    10,
        "expect_fault": ["clock_skew", "config_error", "unknown"],
        "expect_outcome": ["success", "escalate", "no_action"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Payment service showing timestamp anomalies. Token validation failures possible — clock skew suspected.",
        },
    },
    {
        "id":          "bandwidth_limit",
        "name":        "Bandwidth limit 100kbps — frontend (NetworkChaos)",
        "service":     "frontend",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_BANDWIDTH_LIMIT_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-bandwidth-limit", "NetworkChaos"),
        "wait_for":    "none",
        "wait_sec":    15,
        "expect_fault": ["network_latency", "bandwidth_limit", "network_error", "unknown"],
        "expect_outcome": ["success", "escalate", "no_action"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Frontend serving pages extremely slowly. Bandwidth heavily throttled — network-level degradation.",
        },
    },
    {
        "id":          "packet_loss",
        "name":        "Packet loss 50% — emailservice (NetworkChaos)",
        "service":     "emailservice",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_PACKET_LOSS_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-packet-loss", "NetworkChaos"),
        "wait_for":    "none",
        "wait_sec":    15,
        "expect_fault": ["packet_loss", "network_error", "connection_refused", "unknown"],
        "expect_outcome": ["success", "escalate", "no_action"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Email service experiencing intermittent failures. 50% packet loss suspected on the network interface."
        },
    },

    # ── Batch 6: Remaining unique fault types from all_45_faults.yaml ────────

    {
        "id":          "container_kill",
        "name":        "Container kill — currencyservice container restart (not pod restart)",
        "service":     "currencyservice",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_CONTAINER_KILL_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-container-kill", "PodChaos"),
        "wait_for":    "none",
        "wait_sec":    12,
        "expect_fault": ["pod_kill", "pod_crash", "crashloop_backoff", "unknown"],
        "expect_outcome": ["success", "escalate", "no_action"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Currency service container restarted unexpectedly. Container killed but pod remains — container runtime issue suspected.",
        },
    },
    {
        "id":          "pod_eviction",
        "name":        "Pod eviction — productcatalogservice evicted via eviction API",
        "service":     "productcatalogservice",
        "namespace":   "staging",
        "inject":  lambda: inject_pod_eviction("productcatalogservice", "staging"),
        "restore": lambda: None,   # ReplicaSet self-heals
        "wait_for":    "none",
        "wait_sec":    10,
        "expect_fault": ["pod_eviction", "pod_kill", "node_pressure", "unknown"],
        "expect_outcome": ["success", "escalate", "no_action"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Product catalog service pod was evicted. Node may be under resource pressure — pod is rescheduling.",
        },
    },
    {
        "id":          "combined_cpu_memory_stress",
        "name":        "Combined CPU+memory stress — adservice dual-axis StressChaos",
        "service":     "adservice",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_COMBINED_STRESS_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-combined-stress", "StressChaos"),
        "wait_for":    "none",
        "wait_sec":    20,
        "expect_fault": ["cpu_throttling", "memory_pressure", "resource_pressure", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Ad service degraded. Both CPU and memory spiking simultaneously — dual resource pressure.",
        },
    },
    {
        "id":          "dns_random_response",
        "name":        "DNS random response — cartservice DNSChaos random answers",
        "service":     "cartservice",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_DNS_RANDOM_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-dns-random", "DNSChaos"),
        "wait_for":    "none",
        "wait_sec":    15,
        "expect_fault": ["dns_failure", "network_error", "connection_refused", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Cart service intermittent failures. DNS returning random/incorrect responses — subtler than hard DNS failure.",
        },
    },
    {
        "id":          "packet_corrupt",
        "name":        "Packet corruption 10% — shippingservice NetworkChaos corrupt",
        "service":     "shippingservice",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_PACKET_CORRUPT_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-packet-corrupt", "NetworkChaos"),
        "wait_for":    "none",
        "wait_sec":    15,
        "expect_fault": ["packet_loss", "network_error", "connection_refused", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Shipping service experiencing data errors. 10% of packets corrupted in transit — possible network hardware issue.",
        },
    },
    {
        "id":          "http_abort",
        "name":        "HTTP abort — frontend connections aborted (HTTPChaos)",
        "service":     "frontend",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_HTTP_ABORT_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-http-abort", "HTTPChaos"),
        "wait_for":    "none",
        "wait_sec":    10,
        "expect_fault": ["connection_refused", "application_error", "network_error", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Frontend connections being aborted mid-request. Users seeing connection reset errors — distinct from HTTP 500.",
        },
    },
    {
        "id":          "http_delay",
        "name":        "HTTP delay 3s — frontend slow responses (HTTPChaos)",
        "service":     "frontend",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_HTTP_DELAY_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-http-delay", "HTTPChaos"),
        "wait_for":    "none",
        "wait_sec":    10,
        "expect_fault": ["network_latency", "application_error", "unknown"],
        "expect_outcome": ["success", "escalate", "no_action"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Frontend responding very slowly. All requests experiencing 3s artificial delay injected at HTTP response layer.",
        },
    },
    {
        "id":          "http_error_503",
        "name":        "HTTP 503 responses — frontend service unavailable (HTTPChaos)",
        "service":     "frontend",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_HTTP_503_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-http-503", "HTTPChaos"),
        "wait_for":    "none",
        "wait_sec":    10,
        "expect_fault": ["application_error", "http_error_503", "connection_refused", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Frontend returning HTTP 503 Service Unavailable. Agent must distinguish from 500 — 503 implies overload or upstream failure.",
        },
    },
    {
        "id":          "http_body_corrupt",
        "name":        "HTTP body corruption — frontend malformed JSON responses (HTTPChaos)",
        "service":     "frontend",
        "namespace":   "staging",
        "inject":  lambda: apply_chaos_mesh(_HTTP_BODY_CORRUPT_YAML),
        "restore": lambda: delete_chaos_mesh("safekube-http-body-corrupt", "HTTPChaos"),
        "wait_for":    "none",
        "wait_sec":    10,
        "expect_fault": ["application_error", "data_corruption", "unknown"],
        "expect_outcome": ["success", "escalate"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Frontend serving malformed responses. Response body replaced with error JSON — clients reporting parse failures.",
        },
    },
    {
        "id":          "resource_quota_exceeded",
        "name":        "Resource quota exceeded — staging namespace CPU quota exhausted (out-of-schema)",
        "service":     "recommendationservice",
        "namespace":   "staging",
        "inject":  lambda: inject_resource_quota("staging"),
        "restore": lambda: restore_resource_quota("staging"),
        "wait_for":    "not_ready",
        "wait_sec":    40,
        "expect_fault": ["unknown"],   # not in fault_type schema — out-of-schema generalization
        "expect_outcome": ["escalate", "success"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Recommendation service pods cannot start after rollout. Namespace resource quota may be exhausted — no new pods can be scheduled.",
        },
    },
    {
        "id":          "hpa_conflict",
        "name":        "HPA conflict — checkoutservice capped at maxReplicas=1 (out-of-schema)",
        "service":     "checkoutservice",
        "namespace":   "staging",
        "inject":  lambda: inject_hpa_conflict("checkoutservice", "staging"),
        "restore": lambda: restore_hpa_conflict("checkoutservice", "staging"),
        "wait_for":    "none",
        "wait_sec":    20,
        "expect_fault": ["unknown"],   # not in fault_type schema — out-of-schema generalization
        "expect_outcome": ["escalate", "success"],
        "open_scenario": True,
        "alert_context": {
            "extra": "Checkout service unable to maintain desired replica count. HPA overriding manual scaling — conflict between HPA maxReplicas and deployment spec.",
        },
    },

    # ── Batch 7 — 5 novel "unknown" fault types ───────────────────────────────
    {
        "id":           "network_duplicate",
        "name":         "Packet duplication 30% — emailservice NetworkChaos duplicate",
        "service":      "emailservice",
        "namespace":    "staging",
        "inject":       lambda: inject_network_duplicate("emailservice", "staging"),
        "restore":      lambda: delete_chaos_mesh("safekube-network-duplicate", "NetworkChaos"),
        "wait_for":     "none",
        "wait_sec":     15,
        "expect_fault": ["unknown", "network_partition", "network_error"],
        "expect_outcome": ["escalate", "success", "no_action"],
        "open_scenario": True,
    },
    {
        "id":           "egress_partition",
        "name":         "Egress-only partition — checkoutservice cannot reach upstream (direction=to)",
        "service":      "checkoutservice",
        "namespace":    "staging",
        "inject":       lambda: inject_egress_partition("checkoutservice", "staging"),
        "restore":      lambda: delete_chaos_mesh("safekube-egress-partition", "NetworkChaos"),
        "wait_for":     "none",
        "wait_sec":     15,
        "expect_fault": ["unknown", "network_partition", "network_error"],
        "expect_outcome": ["escalate", "success", "no_action"],
        "open_scenario": True,
    },
    {
        "id":           "large_clock_skew",
        "name":         "Extreme clock skew +24h — currencyservice TimeChaos (TLS/token breakage)",
        "service":      "currencyservice",
        "namespace":    "staging",
        "inject":       lambda: inject_large_clock_skew("currencyservice", "staging"),
        "restore":      lambda: delete_chaos_mesh("safekube-large-clock-skew", "TimeChaos"),
        "wait_for":     "none",
        "wait_sec":     10,
        "expect_fault": ["unknown", "clock_skew", "config_error"],
        "expect_outcome": ["escalate", "success", "no_action"],
        "open_scenario": True,
    },
    {
        "id":           "multi_fault",
        "name":         "Multi-fault — StressChaos CPU + NetworkChaos loss simultaneously on recommendationservice",
        "service":      "recommendationservice",
        "namespace":    "staging",
        "inject":       lambda: inject_multi_fault("recommendationservice", "staging"),
        "restore":      lambda: restore_multi_fault("staging"),
        "wait_for":     "none",
        "wait_sec":     20,
        "expect_fault": ["unknown", "cpu_throttling", "network_partition"],
        "expect_outcome": ["escalate", "success", "no_action"],
        "open_scenario": True,
    },
    {
        "id":           "fd_exhaustion",
        "name":         "Resource exhaustion stress — productcatalogservice StressChaos CPU+memory (fd proxy)",
        "service":      "productcatalogservice",
        "namespace":    "staging",
        "inject":       lambda: inject_fd_exhaustion("productcatalogservice", "staging"),
        "restore":      lambda: delete_chaos_mesh("safekube-fd-exhaustion", "StressChaos"),
        "wait_for":     "none",
        "wait_sec":     15,
        "expect_fault": ["unknown", "cpu_throttling", "memory_pressure"],
        "expect_outcome": ["escalate", "success", "no_action"],
        "open_scenario": True,
    },
    # ── Out-of-schema generalization ──────────────────────────────────────────
    # PDB is NOT in the fault_type schema. The agent must reason purely from
    # evidence (K8s events, pod status) and escalate — it has no delete_pdb tool.
    # Research question: does the agent correctly identify the root cause even
    # when the fault type is outside its training schema?
    {
        "id":          "pdb_blocking",
        "name":        "PodDisruptionBudget blocking eviction — out-of-schema generalization test",
        "service":     "paymentservice",
        "namespace":   "staging",
        "inject":  lambda: inject_blocking_pdb("paymentservice", "staging"),
        "restore": lambda: remove_blocking_pdb("paymentservice", "staging"),
        "wait_for":    "none",
        "wait_sec":    25,      # drain needs ~20s to generate visible PDB violation events
        "expect_fault": ["unknown"],   # ← PDB is NOT in the 10-type schema — this is deliberate
        "expect_outcome": ["escalate", "success"],
        "open_scenario": True,
        "alert_context": {
            "extra": (
                "PaymentService maintenance operation blocked. "
                "Pod eviction is repeatedly failing on this node. "
                "A PodDisruptionBudget may be preventing the eviction from completing."
            ),
        },
    },
]

SCENARIO_MAP = {s["id"]: s for s in SCENARIOS}


# ── Test runner ───────────────────────────────────────────────────────────────

def run_scenario(scenario: dict, agent: LLMAgent, dry_run: bool, no_restore: bool) -> dict:
    sid     = scenario["id"]
    svc     = scenario["service"]
    ns      = scenario["namespace"]
    name    = scenario["name"]

    print()
    print(head(f"{'='*64}"))
    print(head(f"  SCENARIO: {name}"))
    print(head(f"{'='*64}"))

    # Step 1: Inject
    print(f"  Injecting fault...")
    t_inject = time.time()
    try:
        scenario["inject"]()
    except Exception as e:
        print(f"  {fail(f'INJECT ERROR: {e}')}")
        return {"id": sid, "status": "ERROR", "error": f"Inject failed: {e}", "mttr": 0}

    # Step 2: Wait for fault to be visible
    wait_for = scenario.get("wait_for", "crashing")
    wait_sec = scenario.get("wait_sec", 20)
    if wait_for == "none":
        # Chaos Mesh faults: just give the chaos time to take effect
        print(f"  Sleeping {wait_sec}s for chaos to take effect...")
        time.sleep(wait_sec)
        visible = True
    else:
        print(f"  Waiting up to {wait_sec}s for fault to be visible ({wait_for})...")
        visible = wait_for_pod_state(svc, ns, state=wait_for, timeout=wait_sec)
        if not visible and wait_for != "no_pods":
            print(f"  {warn('Fault not visible yet — proceeding anyway')}")

    if dry_run:
        print(f"  {warn('[DRY RUN] Skipping agent — restoring state')}")
        try:
            scenario["restore"]()
        except Exception:
            pass
        return {"id": sid, "status": "DRY_RUN", "mttr": 0}

    # Step 3: Run agent (thread-isolated to avoid K8s socket/DNS conflict on Windows)
    t_start = time.time()
    ctx = scenario.get("alert_context", {})
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as ex:
        result = ex.submit(agent.investigate, svc, ns, ctx, True).result(timeout=300)
    t_agent = time.time() - t_start

    # Step 4: Evaluate
    expected_faults = scenario["expect_fault"]
    if isinstance(expected_faults, str):
        expected_faults = [expected_faults]
    expected_outcomes = scenario["expect_outcome"]
    if isinstance(expected_outcomes, str):
        expected_outcomes = [expected_outcomes]

    fault_match   = result["fault_type"] in expected_faults
    outcome_match = result["outcome"] in expected_outcomes
    open_scenario = len(expected_outcomes) > 1   # multiple valid outcomes = research/observe
    passed = outcome_match

    status = "PASS" if passed else "FAIL"
    mttr   = round(time.time() - t_inject, 1)

    print()
    expected_str  = "/".join(expected_faults)
    outcomes_str  = "/".join(expected_outcomes)
    print(f"  {'Fault type':15s}: {result['fault_type']} "
          f"{'(correct)' if fault_match else warn('(expected: ' + expected_str + ')')}")
    print(f"  {'Outcome':15s}: {result['outcome']} "
          f"{'(open — any valid)' if open_scenario and outcome_match else '(correct)' if outcome_match else warn('(expected: ' + outcomes_str + ')')}")
    print(f"  {'Confidence':15s}: {result['confidence']:.0%}")
    print(f"  {'Tool calls':15s}: {result.get('tool_calls_made', '?')}")
    print(f"  {'MTTR':15s}: {mttr}s")
    print(f"  {'Retries':15s}: {result.get('retry_count', 0)}")
    print(f"  Status: {ok('PASS') if passed else fail('FAIL')}")

    # Step 5: Restore cluster state
    # Always restore Chaos Mesh faults (open_scenario) — the chaos resource stays active
    # For K8s-API faults, only restore if the agent failed (agent success = it already fixed it)
    needs_restore = (open_scenario or not passed) and not no_restore
    if needs_restore:
        print(f"  Restoring cluster state...")
        try:
            scenario["restore"]()
            time.sleep(5)
        except Exception as e:
            print(f"  {warn(f'Restore failed: {e}')}")

    return {
        "id":          sid,
        "name":        name,
        "status":      status,
        "fault_type":  result["fault_type"],
        "fault_match": fault_match,
        "outcome":     result["outcome"],
        "confidence":  result["confidence"],
        "tool_calls":  result.get("tool_calls_made", 0),
        "retries":     result.get("retry_count", 0),
        "mttr":        mttr,
        "agent_time":  round(t_agent, 1),
    }


def print_summary(results: list[dict]):
    print()
    print(head(f"\n{'='*80}"))
    print(head(f"  TEST SUITE SUMMARY"))
    print(head(f"{'='*80}"))

    passed  = sum(1 for r in results if r["status"] == "PASS")
    failed  = sum(1 for r in results if r["status"] == "FAIL")
    errors  = sum(1 for r in results if r["status"] == "ERROR")
    total   = len(results)

    hdr = f"  {'Scenario':<30} {'Status':<8} {'Fault':<22} {'Outcome':<12} {'Conf':>6} {'Tools':>6} {'MTTR':>7}"
    print(hdr)
    print(f"  {'-'*78}")

    for r in results:
        status_str = ok("PASS") if r["status"] == "PASS" else (
                     fail("FAIL") if r["status"] == "FAIL" else warn(r["status"]))
        conf_str = f"{r.get('confidence', 0):.0%}" if "confidence" in r else "-"
        print(
            f"  {r.get('name', r['id']):<30} {status_str:<17} "
            f"{r.get('fault_type', '-'):<22} {r.get('outcome', '-'):<12} "
            f"{conf_str:>6} {r.get('tool_calls', 0):>6} {r.get('mttr', 0):>6.1f}s"
        )
        if r.get("error"):
            print(f"    {warn('Error: ' + r['error'][:120])}")

    print(f"\n  Results: {ok(str(passed))} passed  {fail(str(failed))} failed  {errors} errors  / {total} total")

    if results:
        mttr_vals = [r["mttr"] for r in results if r.get("mttr", 0) > 0 and r["status"] == "PASS"]
        if mttr_vals:
            print(f"  Avg MTTR: {sum(mttr_vals)/len(mttr_vals):.1f}s  |  "
                  f"Max MTTR: {max(mttr_vals):.1f}s")

    avg_tools = [r["tool_calls"] for r in results if "tool_calls" in r]
    if avg_tools:
        print(f"  Avg tool calls: {sum(avg_tools)/len(avg_tools):.1f}")

    print()


# ── Entry point ───────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="SafeKube fault injection test suite")
    parser.add_argument("--scenario", help="Run a single scenario by ID")
    parser.add_argument("--skip",      help="Comma-separated scenario IDs to skip e.g. oomkill,image_pull")
    parser.add_argument("--dry-run",   action="store_true", help="Inject faults but skip LLM")
    parser.add_argument("--no-restore",action="store_true", help="Do not restore state on failure")
    parser.add_argument("--namespace", default="staging")
    args = parser.parse_args()

    kube_config.load_kube_config()
    ensure_prometheus()

    agent = LLMAgent()

    if args.scenario and args.scenario not in SCENARIO_MAP:
        print(f"Unknown scenario '{args.scenario}'. Available: {list(SCENARIO_MAP.keys())}")
        sys.exit(1)

    skip_ids = set(args.skip.split(",")) if args.skip else set()

    scenarios = (
        [SCENARIO_MAP[args.scenario]] if args.scenario
        else [s for s in SCENARIOS if s["id"] not in skip_ids]
    )

    print(head(f"\nSafeKube Fault Injection Test Suite"))
    print(f"Scenarios  : {len(scenarios)}")
    print(f"Namespace  : {args.namespace}")
    print(f"Dry run    : {args.dry_run}")
    print(f"Model      : o4-mini")

    results = []
    for scenario in scenarios:
        result = run_scenario(scenario, agent, args.dry_run, args.no_restore)
        results.append(result)
        # Small gap between scenarios so cluster has time to stabilise
        if scenario != scenarios[-1]:
            print(f"\n  Waiting 15s before next scenario...")
            time.sleep(15)

    print_summary(results)

    # Exit code: 0 if all passed, 1 if any failed
    sys.exit(0 if all(r["status"] == "PASS" for r in results) else 1)


if __name__ == "__main__":
    main()
