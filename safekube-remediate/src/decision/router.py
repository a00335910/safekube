"""FastAPI router for decision service."""

from datetime import datetime, timezone
from fastapi import APIRouter
from pydantic import BaseModel
from src.common.schemas import HealthResponse
from src.decision.selector import RemediationSelector
from src.decision.policy_engine import PolicyEngine
from src.decision.risk_scorer import RiskScorer

router = APIRouter(prefix="/decision", tags=["decision"])
selector = RemediationSelector()
policy_engine = PolicyEngine()
risk_scorer = RiskScorer()


class DecisionRequest(BaseModel):
    root_cause: str
    classifier_confidence: float
    incident_data: dict
    diagnosis: dict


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
    # Stage 1: Select remediation
    selection = selector.select(request.root_cause, request.incident_data, request.diagnosis)

    # Stage 2: Policy validation
    policy_result = await policy_engine.validate(selection, request.incident_data)

    if not policy_result["allowed"]:
        return {
            "action": "BLOCKED",
            "selection": selection,
            "policy_result": policy_result,
            "risk": None,
        }

    # Stage 3: Risk scoring
    runbook = selection["selected_runbook"]
    risk = risk_scorer.score(
        classifier_confidence=request.classifier_confidence,
        remediation_confidence=selection["confidence"],
        action_risk_value=runbook.get("risk_value", 0.5),
        affected_service=request.incident_data.get("affected_service", "unknown"),
        namespace=request.incident_data.get("namespace", "staging"),
    )

    return {
        "action": risk["tier_name"],
        "selection": selection,
        "policy_result": policy_result,
        "risk": risk,
    }