# SafeKube — API Contracts

This document defines the data contracts between all SafeKube components: alert format, agent response schema, tool call format, risk scorer output, and incident memory record.

---

## 1. Alert Message

Sent from Watcher → Diagnosis Agent as the initial user message.

**Format:**
```
ALERT: <service> in namespace <namespace> requires investigation.
Trigger: <trigger_reason>
Restart count: <n>
<optional extra context lines>
```

**Fields:**
| Field | Source | Example |
|---|---|---|
| `service` | K8s deployment name | `cartservice` |
| `namespace` | K8s namespace | `staging` |
| `trigger` | Alert rule that fired | `pod terminated with reason=OOMKilled` |
| `restart_count` | From pod status | `5` |
| `extra` | Free-text symptom hint | `Redis connection errors visible in application logs` |
| `other_degraded` | Cross-service health check | `Other degraded services: frontend, checkoutservice` |
| `previous_incident` | From IncidentMemory | `Previous incident: increase_memory fixed oomkilled 3 days ago` |

**Example:**
```
ALERT: cartservice in namespace staging requires investigation.
Trigger: pod terminated with reason=OOMKilled
Restart count: 5
Other degraded services: none
Previous incident: increase_memory fixed oomkilled 3 days ago — this fixed it
```

---

## 2. Agent Response Schema

The final structured JSON the LLM must return to conclude an investigation. All fields are required.

```json
{
  "fault_type": "<oomkilled|crashloop|image_pull_error|connection_refused|config_error|cpu_throttling|probe_failure|hpa_issue|node_pressure|missing_secret|unknown>",
  "root_cause": "<one sentence — if fault_type is unknown, describe what you observed precisely>",
  "action_taken": "<what tool was called and what it changed, or 'none' if escalating>",
  "outcome": "<success|failed|escalate|no_action>",
  "confidence": 0.0,
  "reasoning": "<brief reasoning chain — what evidence led to this conclusion>"
}
```

**fault_type values (fixed enumeration — deliberately limited):**

| Value | When to use |
|---|---|
| `oomkilled` | Pod terminated with OOMKilled reason |
| `crashloop` | CrashLoopBackOff, repeated restarts, non-OOM exit |
| `image_pull_error` | ImagePullBackOff, ErrImagePull, wrong image |
| `connection_refused` | App logs show connection refused / timeout to dependency |
| `config_error` | Misconfigured env var, bad selector, missing configmap/secret, wrong probe path |
| `cpu_throttling` | CPU limit too low, throttled, Prometheus shows sustained throttle |
| `probe_failure` | Readiness or liveness probe path/port/timing wrong |
| `hpa_issue` | HPA at max replicas, wrong target, misconfigured scaling |
| `node_pressure` | Node cordoned, MemoryPressure, DiskPressure, Unschedulable |
| `missing_secret` | Secret reference in deployment doesn't exist in cluster |
| `unknown` | Any fault not matching above — describe in root_cause |

**Note:** New fault types observed in testing (network_policy_block, init_container_failure, wrong_service_selector, wrong_image_runtime, etc.) are intentionally NOT added to this enumeration. The research finding is that the agent correctly handles these as `unknown` with accurate `root_cause` and `action_taken`. See agent_behaviour.md Finding 8.

**outcome values:**

| Value | Meaning |
|---|---|
| `success` | Fix applied, pod/service recovery confirmed |
| `failed` | Fix applied but service did not recover (triggers one retry) |
| `escalate` | Cannot resolve — diagnostic bundle sent to on-call |
| `no_action` | Investigated, found no active fault (self-healed or false alarm) |

---

## 3. Tool Call Format

All tools follow the OpenAI function-calling JSON schema.

### Read Tool Call (example)
```json
{
  "tool_call_id": "call_abc123",
  "name": "get_pod_status",
  "arguments": {
    "namespace": "staging",
    "service": "cartservice"
  }
}
```

### Write Tool Call (example — confidence required)
```json
{
  "tool_call_id": "call_xyz456",
  "name": "increase_memory",
  "arguments": {
    "namespace": "staging",
    "deployment": "cartservice",
    "new_limit": "512Mi",
    "new_request": "256Mi",
    "confidence": 0.95
  }
}
```

The `confidence` field (0.0–1.0) is required on every write tool. It flows directly into the RiskScorer.

### Tool Result Format (returned to agent)
```
Tool result as plain text string. Examples:

"Pod status for cartservice in staging:
  pod_name=cartservice-abc123  phase=Running ready=False restarts=5 last_terminated=OOMKilled"

"Memory updated for cartservice: limit 64Mi -> 512Mi, request -> 256Mi"

"Unknown tool: nonexistent_tool"
```

Control characters (below 0x20 except \n \r \t) are stripped from all tool results before appending to message history. This prevents JSON encoding failures caused by binary data in terminated container status fields.

---

## 4. Risk Scorer Output

Produced by `RiskScorer.score()` before any write tool executes.

```python
{
  "score": 0.215,           # float [0.0, 1.0]
  "tier": 1,                # int: 1=AUTO, 2=NOTIFY, 3=BLOCK
  "tier_name": "AUTO_EXECUTE",
  "cost_impact": 0.450,     # action cost factor
  "approved": True,         # bool
  "message": "Approved: AUTO_EXECUTE (risk=0.215)"
}
```

**Score formula:**
```
score = (
  ACTION_RISK    × 0.25 +   # action-level blast radius
  REVERSIBILITY  × 0.20 +   # how reversible is the action
  (1 - confidence) × 0.20 + # LLM uncertainty
  NS_SENSITIVITY × 0.15 +   # production/staging/default
  TIME_FACTOR    × 0.10 +   # business hours vs 2am
  INCIDENT_COUNT × 0.05 +   # recent incident frequency
  COST_IMPACT    × 0.05     # compute/memory cost change
)
```

**Logged per write tool execution:**
```json
{
  "timestamp": "2026-03-18T22:27:27.431893+00:00",
  "level": "INFO",
  "component": "decision.risk_scorer",
  "message": "Risk score: 0.236 -> Tier 1 (AUTO_EXECUTE) [cost_impact=0.300]",
  "incident_id": null
}
```

---

## 5. Incident Memory Record

Written by `IncidentMemory.record()` after each investigation completes.

```json
{
  "timestamp": "2026-03-18T22:27:27Z",
  "service": "cartservice",
  "namespace": "staging",
  "fault_type": "oomkilled",
  "action_taken": "increase_memory",
  "outcome": "success"
}
```

Stored in `data/incident_memory.json` (JSON Lines format).

**Recall format** (injected into next alert for same service):
```
Previous incident on cartservice: increase_memory fixed oomkilled on 2026-03-18 — this fixed it
```

If prior outcome was `escalate`:
```
Previous incident on cartservice: escalated oomkilled on 2026-03-18 — try a different approach
```

---

## 6. Stream Callback Payload

Used by the demo UI. `stream_callback(dict)` is called after each tool result.

```python
{
  "index":    1,                          # int — tool call sequence number
  "name":     "get_pod_status",           # str — tool name
  "args":     {"namespace": "staging",    # dict — tool args (confidence excluded)
               "service": "cartservice"},
  "conf":     0.95,                       # float | None — confidence (write tools only)
  "result":   "Pod status for ...",       # str — tool result text
  "is_write": False,                      # bool — True for write tools
}
```

---

## 7. Scenario Definition (Test Suite)

Each entry in `SCENARIOS` list in `scripts/test_suite.py`:

```python
{
  "id":           "oomkill",              # unique scenario ID
  "name":         "OOMKilled — ...",      # human-readable name
  "service":      "cartservice",          # target K8s deployment
  "namespace":    "staging",
  "inject":       lambda: ...,            # callable — injects the fault
  "restore":      lambda: ...,            # callable — restores cluster state
  "wait_for":     "crashing",            # "crashing"|"not_ready"|"no_pods"|"none"
  "wait_sec":     30,                     # seconds to sleep/poll before agent runs
  "expect_fault": ["oomkilled", "..."],   # list of acceptable fault_type values
  "expect_outcome": "success",            # str or list of acceptable outcomes
  "open_scenario": True,                  # if True: always restore (Chaos Mesh)
  "alert_context": {                      # extra fields passed to _build_alert_message
      "trigger": "pod terminated with reason=OOMKilled",
      "restart_count": 5,
      "extra": "...",
  },
}
```

**wait_for values:**
| Value | Behaviour |
|---|---|
| `crashing` | Polls until pod phase == CrashLoopBackOff or init crash |
| `not_ready` | Polls until pod ready == False |
| `no_pods` | Polls until 0 pods found for service |
| `none` | Sleeps `wait_sec` seconds (for Chaos Mesh faults that don't affect pod phase) |
