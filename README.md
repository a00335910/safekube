# SafeKube — Autonomous Kubernetes Remediation Agent

SafeKube is a research system that uses an LLM agent (o4-mini) to autonomously diagnose and remediate Kubernetes faults. The agent receives an alert, investigates the cluster using a set of read-only and write tools, applies a fix if it has sufficient confidence, and concludes with a structured outcome. All write actions pass through a safety layer (PolicyEngine + RiskScorer) before execution.

## Research Goal

Test whether a general-purpose LLM can autonomously remediate Kubernetes faults without any hardcoded fault→action mappings. The agent is given tools and K8s observability data — nothing else. No hints, no decision trees.

## Quick Start

```bash
# 1. Start the kind cluster (if not running)
kind create cluster --config k8s/kind-cluster.yaml

# 2. Install Chaos Mesh
helm install chaos-mesh chaos-mesh/chaos-mesh \
  --namespace chaos-mesh --create-namespace \
  -f k8s/chaos-mesh/values.yaml

# 3. Port-forward Prometheus
kubectl port-forward -n monitoring svc/prometheus-server 9090:80 &

# 4. Run the test suite (43 scenarios)
python scripts/test_suite.py

# 5. Run a single scenario
python scripts/test_suite.py --scenario oomkill

# 6. Dry run (inject faults only, skip LLM)
python scripts/test_suite.py --dry-run
```

## Test Suite

43 scenarios across 8 batches covering 40 unique fault types. See `docs/evaluation_protocol.md` for the full scenario list and results.

```bash
python scripts/test_suite.py                          # run all 43
python scripts/test_suite.py --scenario oomkill       # single scenario
python scripts/test_suite.py --skip oomkill,image_pull  # skip scenarios
python scripts/test_suite.py --dry-run               # inject only, no LLM
```

## Project Structure

```
src/
  diagnosis/
    llm_agent.py        # LLM agent loop (o4-mini, up to 10 iterations)
    agent_tools.py      # 36 tools: 19 read-only + 17 write
  decision/
    policy_engine.py    # Namespace/freeze-window policy checks
    risk_scorer.py      # 7-factor weighted risk → Tier 1/2/3
    conflict_detector.py
    selector.py
  executor/             # Action execution pipeline
  learning/             # Feedback + outcome store
  explainability/       # Explanation generator
scripts/
  test_suite.py         # Fault injection test suite
  watcher.py            # Continuous cluster watcher
docs/
  architecture.md       # Full system architecture
  agent_behaviour.md    # Observed agent behaviour + research findings
  api_contracts.md      # Internal API contracts
```

## Key Design Decisions

- **No hardcoding**: Zero fault→action mappings in code or prompts. The LLM reasons from K8s data alone.
- **Safety layer**: Every write tool call passes through PolicyEngine (namespace rules, freeze windows) and RiskScorer (7-factor weighted score → auto/notify/block).
- **Confidence gate**: All write tools require the LLM to declare a confidence value. Low confidence + high-risk action → HUMAN_APPROVAL → blocked.
- **Retry loop**: If remediation fails, the agent re-investigates once with context from the previous attempt.
- **Chaos Mesh**: Used for network, CPU, memory, and pod-level faults that cannot be simulated via K8s API alone.

See `docs/architecture.md` for the full system design and `docs/agent_behaviour.md` for all observed results.
