"""Action selector - passes the LLM agent's action directly into the decision pipeline.

The old RemediationSelector loaded YAML runbooks and used an LLM to rank them.
With the unified LLMAgent, classification + action selection happen in a single call,
so this layer is now a thin adapter that normalises the LLM output into the shape
expected by PolicyEngine, RiskScorer, and Executor.
"""

from src.common.logger import get_logger

logger = get_logger("decision.selector")

# Risk values per action type (replaces runbook.risk_level / risk_value).
# Scale: 0 = no risk, 1 = maximum risk.
ACTION_RISK_VALUES: dict[str, float] = {
    "collect_diagnostics": 0.10,
    "restart":             0.25,
    "increase_memory":     0.30,
    "increase_cpu":        0.30,
    "scale_up":            0.35,
    "fix_image":           0.55,
    "rollback":            0.65,
    "restart_coredns":     0.70,
}


class ActionSelector:
    """Wraps LLM agent output into the action dict used by the rest of the pipeline."""

    def select(self, llm_output: dict, incident_data: dict) -> dict:
        """Return a normalised action dict from the LLM agent output.

        Args:
            llm_output:    Full dict returned by LLMAgent.analyse().
            incident_data: Runtime incident context (service, namespace, …).

        Returns:
            {
                "action":      {type, target_deployment, namespace, parameters},
                "confidence":  float,
                "reasoning":   str,
                "fault_type":  str,
                "risk_value":  float,
            }
        """
        action = llm_output.get("action", {})
        fault_type = llm_output.get("fault_type", "unknown")
        confidence = llm_output.get("fault_confidence", 0.5)
        reasoning = llm_output.get("reasoning", "")

        # Fill in service / namespace from incident_data if the LLM left them blank
        if not action.get("target_deployment"):
            action["target_deployment"] = incident_data.get("affected_service", "unknown")
        if not action.get("namespace"):
            action["namespace"] = incident_data.get("namespace", "staging")

        action_type = action.get("type", "collect_diagnostics")
        risk_value = ACTION_RISK_VALUES.get(action_type, 0.5)

        logger.info(
            f"Action selected: {action_type} on {action['target_deployment']} "
            f"(fault={fault_type}, conf={confidence:.0%}, risk={risk_value})",
            extra={"incident_id": incident_data.get("id")},
        )

        return {
            "action":     action,
            "confidence": confidence,
            "reasoning":  reasoning,
            "fault_type": fault_type,
            "risk_value": risk_value,
        }
