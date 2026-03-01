"""FastAPI router for diagnosis service."""

from datetime import datetime, timezone
from fastapi import APIRouter
from pydantic import BaseModel
from src.common.schemas import HealthResponse
from src.diagnosis.agent import DiagnosisAgent

router = APIRouter(prefix="/diagnosis", tags=["diagnosis"])
agent = DiagnosisAgent()


class DiagnoseRequest(BaseModel):
    incident_type: str
    incident_data: dict


@router.get("/health", response_model=HealthResponse)
async def health_check():
    return HealthResponse(
        status="ok",
        component="diagnosis-agent",
        timestamp=datetime.now(timezone.utc),
    )


@router.post("/diagnose")
async def diagnose_incident(request: DiagnoseRequest):
    """Diagnose root cause of an incident."""
    result = agent.diagnose(request.incident_type, request.incident_data)
    return result