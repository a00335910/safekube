"""Risk Scoring Engine - computes risk score and determines execution tier.

7-factor weighted formula including cost-aware term.
"""

import yaml
from src.common.logger import get_logger
from src.incident.dependency_graph import get_blast_radius

logger = get_logger("decision.risk_scorer")


class RiskScorer:
    """Computes risk scores using the 7-factor weighted formula."""

    def __init__(self):
        config = self._load_config()
        self.weights = config["weights"]
        self.namespace_criticality = config["namespace_criticality"]
        self.tier1_max = config["tiers"]["tier1_max"]
        self.tier2_max = config["tiers"]["tier2_max"]
        self.cost_weights = config.get("cost_weights", {})

    def _load_config(self) -> dict:
        with open("config/risk_weights.yaml") as f:
            data = yaml.safe_load(f)
        return data["risk_scoring"]

    def score(
        self,
        classifier_confidence: float,
        remediation_confidence: float,
        action_risk_value: float,
        affected_service: str,
        namespace: str,
        historical_success_rate: float = 0.0,
        action_type: str = None,
    ) -> dict:
        """Compute the 7-factor risk score.

        Formula:
        R = w1*(1-Cclf) + w2*(1-Crem) + w3*Ract + w4*Bblast
            + w5*Ncrit + w7*Ccost - w6*Hsuccess

        Returns:
            dict with: risk_score, tier, tier_name, factor_breakdown, cost_impact
        """
        w = self.weights

        # Compute each factor
        f_classifier = 1.0 - classifier_confidence
        f_remediation = 1.0 - remediation_confidence
        f_action_risk = action_risk_value
        f_blast = min(get_blast_radius(affected_service) / 10.0, 1.0)
        f_namespace = self.namespace_criticality.get(namespace, self.namespace_criticality.get("default", 0.5))
        f_history = historical_success_rate

        # NEW: Cost impact factor
        f_cost = self.cost_weights.get(action_type, 0.3) if action_type else 0.3

        # 7-factor weighted sum
        risk_score = (
            w.get("classifier_uncertainty", 0.12) * f_classifier +
            w.get("remediation_uncertainty", 0.18) * f_remediation +
            w.get("action_risk", 0.22) * f_action_risk +
            w.get("blast_radius", 0.13) * f_blast +
            w.get("namespace_criticality", 0.13) * f_namespace +
            w.get("cost_impact", 0.12) * f_cost -
            w.get("historical_success", 0.10) * f_history
        )

        # Clamp to 0-1
        risk_score = min(max(risk_score, 0.0), 1.0)

        # Determine tier
        if risk_score < self.tier1_max:
            tier = 1
            tier_name = "AUTO_EXECUTE"
        elif risk_score < self.tier2_max:
            tier = 2
            tier_name = "EXECUTE_AND_NOTIFY"
        else:
            tier = 3
            tier_name = "HUMAN_APPROVAL"

        result = {
            "risk_score": round(risk_score, 4),
            "tier": tier,
            "tier_name": tier_name,
            "cost_impact": round(f_cost, 4),
            "factor_breakdown": {
                "classifier_uncertainty": {"value": round(f_classifier, 4), "weight": w.get("classifier_uncertainty", 0.12), "weighted": round(w.get("classifier_uncertainty", 0.12) * f_classifier, 4)},
                "remediation_uncertainty": {"value": round(f_remediation, 4), "weight": w.get("remediation_uncertainty", 0.18), "weighted": round(w.get("remediation_uncertainty", 0.18) * f_remediation, 4)},
                "action_risk": {"value": round(f_action_risk, 4), "weight": w.get("action_risk", 0.22), "weighted": round(w.get("action_risk", 0.22) * f_action_risk, 4)},
                "blast_radius": {"value": round(f_blast, 4), "weight": w.get("blast_radius", 0.13), "weighted": round(w.get("blast_radius", 0.13) * f_blast, 4)},
                "namespace_criticality": {"value": round(f_namespace, 4), "weight": w.get("namespace_criticality", 0.13), "weighted": round(w.get("namespace_criticality", 0.13) * f_namespace, 4)},
                "cost_impact": {"value": round(f_cost, 4), "weight": w.get("cost_impact", 0.12), "weighted": round(w.get("cost_impact", 0.12) * f_cost, 4)},
                "historical_success": {"value": round(f_history, 4), "weight": w.get("historical_success", 0.10), "weighted": round(w.get("historical_success", 0.10) * f_history, 4)},
            },
        }

        logger.info(
            f"Risk score: {result['risk_score']} -> Tier {tier} ({tier_name}) [cost_impact={f_cost:.3f}]",
            extra={"incident_id": None},
        )

        return result