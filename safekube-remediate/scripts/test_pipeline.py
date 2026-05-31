"""
End-to-end pipeline test (no K8s, no Postgres required).

Runs a real bundle through:
  1. BundleFormatter   -> compact diagnostic string
  2. LLMAgent          -> fault_type + action
  3. ActionSelector    -> normalised action + risk_value
  4. RiskScorer        -> risk score + execution tier
  5. PolicyEngine      -> allow/deny  (DB rate-limit check is skipped offline)

Usage:
  python scripts/test_pipeline.py
  python scripts/test_pipeline.py --bundle data/dataset/bundles_new_linux/oomkilled__cartservice__oomkilled__cartservice__0__51403f.json
  python scripts/test_pipeline.py --fault crashloop_backoff
"""

import argparse
import asyncio
import glob
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.diagnosis.bundle_formatter import format_bundle_for_prompt
from src.diagnosis.llm_agent import LLMAgent
from src.decision.selector import ActionSelector
from src.decision.risk_scorer import RiskScorer


# ── helpers ───────────────────────────────────────────────────────────────────

def pick_bundle(path: str | None, fault: str | None) -> tuple[dict, str]:
    if path:
        with open(path) as f:
            return json.load(f), path

    base = "data/dataset/bundles_new_linux"
    if fault:
        matches = glob.glob(f"{base}/{fault}__*.json")
        if matches:
            with open(matches[0]) as f:
                return json.load(f), matches[0]
        raise FileNotFoundError(f"No bundle found for fault: {fault}")

    # Default: oomkilled
    matches = glob.glob(f"{base}/oomkilled__cartservice__*.json")
    if matches:
        with open(matches[0]) as f:
            return json.load(f), matches[0]

    raise FileNotFoundError("No bundle found. Run from repo root.")


def sep(title: str):
    print(f"\n{'='*60}")
    print(f"  {title}")
    print('='*60)


async def policy_check_offline(action: dict, incident_data: dict) -> dict:
    """Offline policy check - skips the DB rate-limit query."""
    from src.common.config import settings

    namespace = incident_data.get("namespace", "staging")
    action_type = action.get("type", "")

    # Namespace whitelist check (reads YAML, no DB)
    try:
        import yaml
        with open("config/policy_rules.yaml") as f:
            policies = yaml.safe_load(f)["policy"]
        if namespace not in policies["namespace_whitelist"]:
            return {"allowed": False, "reason": f"Namespace '{namespace}' not whitelisted", "violated_rule": "namespace_whitelist"}
    except FileNotFoundError:
        pass  # No policy file -> permissive

    # Protected resource check
    if action_type in ("modify_secret", "modify_rbac", "modify_pv"):
        return {"allowed": False, "reason": f"Protected action: {action_type}", "violated_rule": "protected_resources"}

    return {"allowed": True, "reason": "Policy checks passed (offline: rate-limit skipped)", "violated_rule": None}


# ── main ──────────────────────────────────────────────────────────────────────

async def main():
    parser = argparse.ArgumentParser(description="SafeKube full pipeline test")
    parser.add_argument("--bundle", help="Path to a specific bundle JSON")
    parser.add_argument("--fault", help="Fault type prefix to pick a bundle (e.g. crashloop_backoff)")
    args = parser.parse_args()

    bundle, bundle_path = pick_bundle(args.bundle, args.fault)
    label = bundle.get("label", {}).get("fault_type", "N/A")

    print("SafeKube Pipeline Test")
    print(f"Bundle : {os.path.basename(bundle_path)}")
    print(f"Label  : {label}")

    # ── Stage 1: Formatter ────────────────────────────────────────────────────
    sep("STAGE 1 - BundleFormatter")
    diagnostic = format_bundle_for_prompt(bundle)
    tokens = len(diagnostic) // 4
    print(diagnostic)
    print(f"\n-> {tokens} tokens approx")

    # ── Stage 2: LLM Agent ────────────────────────────────────────────────────
    sep("STAGE 2 - LLM Agent (gpt-4o-mini)")
    agent = LLMAgent()
    llm_out = agent.analyse(bundle)

    print(f"fault_type  : {llm_out['fault_type']}  (conf: {llm_out['fault_confidence']:.0%})")
    print(f"root_cause  : {llm_out['root_cause']}")
    print(f"severity    : {llm_out['severity']}")
    print(f"reasoning   : {llm_out['reasoning']}")
    print(f"action      : {llm_out['action']['type']} -> {llm_out['action']['target_deployment']}")
    print(f"parameters  : {llm_out['action']['parameters']}")
    correct = label.lower() == llm_out["fault_type"].lower()
    print(f"\n-> Label match: {'YES' if correct else 'NO (differs from label)'}")

    # ── Stage 3: ActionSelector ───────────────────────────────────────────────
    sep("STAGE 3 - ActionSelector")
    incident_data = {
        "id": "test-001",
        "affected_service": llm_out["action"].get("target_deployment", "unknown"),
        "namespace": llm_out["action"].get("namespace", "staging"),
        "deployment_context": {"current_replicas": 1},
    }
    selector = ActionSelector()
    selection = selector.select(llm_out, incident_data)

    print(f"action_type : {selection['action']['type']}")
    print(f"target      : {selection['action']['target_deployment']} / {selection['action']['namespace']}")
    print(f"parameters  : {selection['action']['parameters']}")
    print(f"confidence  : {selection['confidence']:.0%}")
    print(f"risk_value  : {selection['risk_value']}")

    # ── Stage 4: PolicyEngine (offline) ──────────────────────────────────────
    sep("STAGE 4 - PolicyEngine (offline)")
    policy_result = await policy_check_offline(selection["action"], incident_data)
    status = "ALLOWED" if policy_result["allowed"] else "DENIED"
    print(f"Status  : {status}")
    print(f"Reason  : {policy_result['reason']}")

    # ── Stage 5: RiskScorer ───────────────────────────────────────────────────
    sep("STAGE 5 - RiskScorer")
    scorer = RiskScorer()
    risk = scorer.score(
        classifier_confidence=selection["confidence"],
        remediation_confidence=selection["confidence"],
        action_risk_value=selection["risk_value"],
        affected_service=incident_data["affected_service"],
        namespace=incident_data["namespace"],
        action_type=selection["action"]["type"],
    )

    print(f"Risk score  : {risk['risk_score']}")
    print(f"Tier        : {risk['tier']} -> {risk['tier_name']}")
    print(f"Cost impact : {risk['cost_impact']}")
    print("\nFactor breakdown:")
    for factor, vals in risk["factor_breakdown"].items():
        print(f"  {factor:<28} value={vals['value']:.3f}  weight={vals['weight']}  weighted={vals['weighted']:.4f}")

    # ── Summary ───────────────────────────────────────────────────────────────
    sep("PIPELINE RESULT")
    print(f"  Fault       : {llm_out['fault_type']} ({llm_out['fault_confidence']:.0%} confidence)")
    print(f"  Action      : {selection['action']['type']} on {selection['action']['target_deployment']}")
    print(f"  Policy      : {status}")
    print(f"  Risk score  : {risk['risk_score']}  ->  {risk['tier_name']}")
    print()


if __name__ == "__main__":
    asyncio.run(main())
