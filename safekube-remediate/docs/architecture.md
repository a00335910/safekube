# SafeKube — System Architecture

## Overview

SafeKube is a closed-loop autonomous remediation system for Kubernetes. When a service degrades, the system detects it, dispatches an LLM agent to investigate and act, records the outcome, and feeds the result back into a learning store. All of this happens without human intervention unless the risk score demands it.

```
Cluster Watcher
     │  alert (service, namespace, context)
     ▼
Diagnosis Agent (LLM — o4-mini)             ┐
  ├─ 19 read tools  ──→ K8s API / Prometheus │
  │                      / Loki / Chaos Mesh │
  ├─ 17 write tools ──→ Safety Layer         │
  │                    ├─ PolicyEngine        │
  │                    └─ RiskScorer          │ feedback
  │                         ├─ Tier 1: AUTO   │
  │                         ├─ Tier 2: NOTIFY │
  │                         └─ Tier 3: BLOCK  │
  └─ outcome {success, escalate, failed,     │
              no_action}                      │
         │                                   │
         ▼                                   │
   Executor / Action Log                     │
         │                                   │
         ▼                                   │
   Learning Store (IncidentMemory) ─────────►┘
         │
         ▼
   Explainability Generator
```

---

## Components

### 1. Watcher (`scripts/watcher.py`)
Polls the Kubernetes API and Prometheus for degraded services. Emits alerts with service name, namespace, trigger reason, restart count, and any observable context (degraded dependencies, recent events). Alerting is threshold-based: pod not-ready > N seconds, or restart count increase.

### 2. Injectable Fault Catalog

The **fault catalog** defines 45 fault types across 7 categories used for test scenario design:

- **PodChaos**: pod_kill, pod_failure, container_kill, oomkilled, crashloop_backoff, image_pull_backoff, readiness_probe_fail, liveness_probe_fail, pod_pending, pod_eviction
- **StressChaos**: cpu_throttling, cpu_spike, memory_pressure, memory_leak_simulation, oomkilled_boundary, combined_stress
- **NetworkChaos**: latency_low, latency_high, latency_jitter, packet_loss_low, packet_loss_high, network_partition, bandwidth_limit, packet_corrupt
- **HTTPChaos**: http_abort, http_delay, http_error_500, http_error_503, http_body_corrupt, http_header_corrupt
- **TimeChaos**: clock_skew_forward, clock_skew_backward, clock_skew_large, clock_skew_gradual
- **K8s API**: resource_quota_exceeded, network_policy_block, missing_secret, missing_configmap, hpa_max_capacity, misconfigured_env, node_not_ready, wrong_service_selector, init_container_failure, wrong_image_runtime
- **IOChaos**: disk_io_latency, disk_io_error, disk_io_bandwidth_limit

**45 = injectable catalog size. 40 = scenarios actually tested across 8 batches. 32 = unique fault types covered.**

### 3. Diagnosis Agent (`src/diagnosis/llm_agent.py`)

The core of SafeKube. An agentic loop powered by o4-mini with OpenAI tool-calling.

**Investigation loop:**
1. Builds an alert message: service, namespace, alert context, incident memory (prior incidents on same service)
2. Sends to o4-mini with 36 tool schemas and the system prompt
3. LLM calls tools in sequence — read tools to gather evidence, write tools to act
4. Loop continues for up to 10 iterations (MAX_ITERATIONS)
5. LLM concludes with structured JSON response (see api_contracts.md)
6. If `outcome == "failed"`, one automatic retry with key findings from first attempt passed as context

**Response schema (fault_type field — deliberately limited):**
```
oomkilled | crashloop | image_pull_error | connection_refused | config_error |
cpu_throttling | probe_failure | hpa_issue | node_pressure | missing_secret | unknown
```
The `unknown` value is intentionally the fallback for any fault not in this list. New fault types are never added to this schema — the research finding is that `action_taken` correctness is independent of `fault_type` label accuracy. See agent_behaviour.md Finding 8.

**Stream callback:** `investigate()` accepts an optional `stream_callback(dict)` called after each tool execution — used by the Streamlit demo UI for real-time streaming.

**Outcomes:**
- `success` — fix applied and recovery confirmed
- `escalate` — cannot resolve; diagnostics bundled for human
- `failed` — fix attempted but did not work (triggers retry)
- `no_action` — investigated, found no active fault (self-healed)

**Design principles:**
- No fault→tool hints anywhere in system prompt or code
- System prompt contains: investigation strategy, root-cause-vs-symptom reasoning directive, safety rules, post-fix conclusion rules, output format
- The LLM draws on its own Kubernetes knowledge to reason about tool selection

### 4. Agent Tools (`src/diagnosis/agent_tools.py`)

**36 callable functions (19 read-only + 17 write).** The LLM cannot act on the cluster directly — all interaction goes through these tools.

**19 Read-only tools (always execute immediately):**

| Tool | Purpose |
|---|---|
| `get_pod_status` | Pod phase, ready state, restart count, waiting/terminated reason |
| `get_pod_logs` | Log lines from pod; `previous=True` for crashed container; `container=<name>` for init containers |
| `get_k8s_events` | K8s events including OOMKilling details with RSS at kill time |
| `query_prometheus` | PromQL instant or range queries against in-cluster Prometheus |
| `query_loki` | LogQL historical log queries — surfaces error patterns, retries, timeouts invisible to K8s API |
| `get_resource_config` | Limits, requests, image, env vars, readiness/liveness probes, **init containers** |
| `get_service_endpoints` | Service selector, ClusterIP, ready/not-ready endpoint IPs |
| `get_node_status` | Node conditions (MemoryPressure, DiskPressure, Ready, **Unschedulable**) |
| `list_pods_in_namespace` | All pods in namespace — cascade/blast-radius detection |
| `get_network_policies` | NetworkPolicies in namespace and whether they target the service |
| `check_pod_connectivity` | TCP connectivity from pod to target host:port via kubectl exec |
| `check_dns_resolution` | DNS lookup from pod via kubectl exec (requires shell in container) |
| `check_http_endpoint` | HTTP GET health check from pod via kubectl exec |
| `get_pod_time` | Current time inside pod vs host — clock skew detection |
| `get_resource_quotas` | ResourceQuota limits and current usage in namespace |
| `get_hpa_status` | HPA current replicas, desired, min/max, CPU target |
| `list_secrets` | Secrets referenced by deployment — checks existence of each |
| `list_configmaps` | ConfigMaps referenced by deployment (volumes, envFrom, **env[].valueFrom**) — checks existence |
| `list_chaos_objects` | Lists active Chaos Mesh CRD objects — makes injected faults visible to the agent |

**17 Write tools (pass through safety layer before execution):**

| Tool | Action | Risk Value |
|---|---|---|
| `collect_diagnostics` | No-op; signals escalation | 0.05 |
| `increase_memory` | Raises memory limit + request | 0.25 |
| `increase_cpu` | Raises CPU limit + request | 0.25 |
| `fix_env_var` | Sets/updates environment variable | 0.30 |
| `scale_up` | Sets replica count | 0.35 |
| `fix_readiness_probe` | Updates probe path/port/timing | 0.35 |
| `fix_liveness_probe` | Updates probe path/port/timing | 0.35 |
| `patch_hpa` | Updates HPA min/max/targetCPU | 0.35 |
| `patch_resource_quota` | Updates ResourceQuota limits | 0.35 |
| `uncordon_node` | Removes cordon from node | 0.35 |
| `fix_image` | Patches container image | 0.40 |
| `fix_service_selector` | Patches Service selector labels | 0.40 |
| `delete_network_policy` | Removes a NetworkPolicy | 0.45 |
| `restart_deployment` | Rolling restart | 0.45 |
| `rollback_deployment` | `kubectl rollout undo` | 0.50 |
| `delete_chaos_object` | Removes active Chaos Mesh fault injection (StressChaos, NetworkChaos, TimeChaos, etc.) | 0.30 |
| `drain_node` | Cordon + drain node | 0.85 |

All write tools require the LLM to include a `confidence` parameter (0.0–1.0). This value flows into the RiskScorer.

### 5. Safety Layer

**PolicyEngine (`src/decision/policy_engine.py`)**

Synchronous policy checks before any write tool executes:
- Namespace whitelist — blocks actions outside `staging`, `default` (configurable)
- Freeze windows — blocks writes during defined maintenance periods
- Rate limits — DB-backed per-service action throttling

**RiskScorer (`src/decision/risk_scorer.py`)**

7-factor weighted formula → numeric risk score [0.0–1.0] → tier:

| Factor | Weight | Example |
|---|---|---|
| Blast radius (action-level) | 0.25 | drain_node=1.0, fix_env_var=0.2 |
| Reversibility | 0.20 | rollback=0.1, drain_node=0.9 |
| Confidence (inverted) | 0.20 | 95% conf → low risk contribution |
| Namespace sensitivity | 0.15 | production=1.0, staging=0.3 |
| Time of day | 0.10 | 2am → higher risk |
| Recent incident count | 0.05 | many incidents → higher |
| Action cost impact | 0.05 | increase_memory → low |

**Tier thresholds:**
- **Tier 1 AUTO_EXECUTE** (score < 0.4): executes immediately, logged
- **Tier 2 EXECUTE_AND_NOTIFY** (0.4–0.7): executes + pages on-call
- **Tier 3 HUMAN_APPROVAL** (> 0.7): blocked, incident escalated

**Observed risk scores (staging namespace, high confidence):**
- `increase_memory` at 95% → 0.18 (Tier 1)
- `fix_env_var` at 90% → 0.18 (Tier 1)
- `fix_readiness_probe` at 90% → 0.21 (Tier 1)
- `rollback_deployment` at 95% → 0.20 (Tier 1)
- `uncordon_node` at 95% → 0.17 (Tier 1)
- `delete_network_policy` at 95% → 0.24 (Tier 1)
- `fix_service_selector` at 80% → 0.24 (Tier 1)

### 6. Executor (`src/executor/`)

Handles Tier 2 and Tier 3 outcomes, notification dispatch (Slack/PagerDuty), and action logging. Routes `escalate` outcomes to on-call with the full diagnostic bundle.

### 7. Incident Memory (`src/learning/store.py`)

Records every investigation: service, fault_type, action_taken, outcome, timestamp. Loaded at the start of each investigation — if the same service had a prior incident, the agent receives: `"Previous incident: increase_memory fixed oomkilled 3 days ago"`. This gives the agent context for recurring faults without requiring a vector database.

### 8. Explainability Generator (`src/explainability/generator.py`)

Produces human-readable summaries of what the agent diagnosed and why it took each action. Output attached to escalation notifications.

### 9. Demo UI (`demo.py`)

Streamlit web application for interactive professor demonstration.

**Features:**
- 14 injectable fault scenarios grouped by category (K8s API / Chaos Mesh) and difficulty (Easy / Medium / Hard)
- Real-time agent tool call streaming via `queue.Queue` + background thread
- Live feed: each tool call shows name, args, confidence, and result as it happens
- Summary panel: outcome badge (FIXED / ESCALATED / NO ACTION), MTTR, confidence, fault type, agent reasoning
- Reset Cluster button: runs all restores + uncordon_all
- Cluster health check on load — shows error with remediation steps if K8s unreachable

**Run:**
```bash
streamlit run demo.py
```

---

## Chaos Mesh Integration

| Chaos Kind | Examples used |
|---|---|
| `StressChaos` | CPU throttling (80% load), memory pressure (200MB workers) |
| `NetworkChaos` | Partition, latency 500ms, packet loss 50%, bandwidth 100kbps |
| `PodChaos` | Pod kill (one-shot), pod failure (persistent) |
| `HTTPChaos` | HTTP 500 responses |
| `TimeChaos` | Clock skew +1h (JVM), clock skew -1h (Node.js) |
| `DNSChaos` | DNS error responses |

**Installation:**
```bash
helm install chaos-mesh chaos-mesh/chaos-mesh \
  --namespace chaos-mesh --create-namespace \
  -f k8s/chaos-mesh/values.yaml
```

**Known limitation:** `kubectl delete networkchaos` and `kubectl delete httpchaos` sometimes hang > 30s in kind clusters. Test suite uses 30s timeout with error handling.

---

## Test Suite (`scripts/test_suite.py`)

**43 scenarios across 8 batches** (40 unique fault types tested from a catalog of 45). Each scenario:
1. Injects the fault via kubectl/K8s API/Chaos Mesh
2. Waits for fault to be visible (polls pod phase or sleeps)
3. Dispatches `LLMAgent.investigate()` in a thread with 300s timeout
4. Evaluates outcome against `expect_outcome` list
5. Restores original state (always for open_scenario, only on failure for fixed scenarios)
6. Prints per-scenario result + final summary table

**CLI flags:**
```bash
python scripts/test_suite.py                          # run all 43
python scripts/test_suite.py --scenario oomkill       # single scenario
python scripts/test_suite.py --skip oomkill,image_pull  # skip scenarios
python scripts/test_suite.py --dry-run               # inject only, no LLM
python scripts/test_suite.py --no-restore            # leave cluster in injected state
```

---

## Monitoring Stack

| Component | Port | Purpose |
|---|---|---|
| Prometheus | 9090 | Metrics collection (cAdvisor, kube-state-metrics) |
| Grafana | 3000 | Dashboards |
| Loki | 3100 | Log aggregation (queried by agent via `query_loki` tool) |
| Promtail | — | Log shipping — deployed as DaemonSet inside kind cluster (`k8s/monitoring/promtail-daemonset.yaml`), collects all staging pod logs with `app`/`namespace`/`pod` labels |

Config in `config/prometheus.yml`, `config/loki.yml`, `config/grafana/`.
