"""FastAPI router for decision service."""

from datetime import datetime, timezone
from fastapi import APIRouter
from pydantic import BaseModel
from src.common.schemas import HealthResponse
from src.decision.selector import ActionSelector
from src.decision.policy_engine import PolicyEngine
from src.decision.risk_scorer import RiskScorer

router = APIRouter(prefix="/decision", tags=["decision"])
selector = ActionSelector()
policy_engine = PolicyEngine()
risk_scorer = RiskScorer()


class DecisionRequest(BaseModel):
    """Input to the decision pipeline.

    llm_output:    Full dict returned by LLMAgent.analyse().
    incident_data: Runtime context — must contain at least:
                   { "id", "affected_service", "namespace",
                     "deployment_context": { "current_replicas": int } }
    """
    llm_output: dict
    incident_data: dict


@router.get("/health", response_model=HealthResponse)
async def health_check():
    return HealthResponse(
        status="ok",
        component="decision-engine",
        timestamp=datetime.now(timezone.utc),
    )


@router.post("/decide")
async def make_decision(request: DecisionRequest):
    """Full decision pipeline: select -> validate -> score."""
    # Stage 1: Normalise LLM output into an action dict
    selection = selector.select(request.llm_output, request.incident_data)
    action = selection["action"]

    # Stage 2: Policy validation
    policy_result = await policy_engine.validate(action, request.incident_data)

    if not policy_result["allowed"]:
        return {
            "tier": "BLOCKED",
            "selection": selection,
            "policy_result": policy_result,
            "risk": None,
        }

    # Stage 3: Risk scoring
    risk = risk_scorer.score(
        classifier_confidence=selection["confidence"],
        remediation_confidence=selection["confidence"],
        action_risk_value=selection["risk_value"],
        affected_service=action.get("target_deployment", "unknown"),
        namespace=action.get("namespace", "staging"),
        action_type=action.get("type"),
    )

    return {
        "tier": risk["tier_name"],
        "selection": selection,
        "policy_result": policy_result,
        "risk": risk,
    }
