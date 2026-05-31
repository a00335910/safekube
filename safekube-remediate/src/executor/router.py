"""FastAPI router for executor service."""

from datetime import datetime, timezone
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from src.common.schemas import HealthResponse
from src.executor.executor import Executor

router = APIRouter(prefix="/executor", tags=["executor"])
executor = Executor()


class ExecuteRequest(BaseModel):
    """Input to the executor.

    decision:      Full response from POST /decision/decide.
    incident_data: Runtime context — same dict passed to the decision service.
    """
    decision: dict
    incident_data: dict


@router.get("/health", response_model=HealthResponse)
async def health_check():
    return HealthResponse(
        status="ok",
        component="executor",
        timestamp=datetime.now(timezone.utc),
    )


@router.post("/execute")
async def execute_action(request: ExecuteRequest):
    """Execute the remediation action produced by the decision engine.

    Only call this when the decision tier is AUTO_EXECUTE or EXECUTE_AND_NOTIFY.
    HUMAN_APPROVAL decisions must be confirmed before being sent here.
    """
    tier = request.decision.get("tier", "")
    if tier == "BLOCKED":
        raise HTTPException(status_code=403, detail="Action was blocked by policy engine")

    result = await executor.execute(request.decision, request.incident_data)
    return result
