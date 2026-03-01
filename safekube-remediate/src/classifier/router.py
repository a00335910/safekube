"""FastAPI router for classifier service."""

from datetime import datetime, timezone
from fastapi import APIRouter
from pydantic import BaseModel
from src.common.schemas import HealthResponse
from src.classifier.setfit_classifier import SetFitClassifier

router = APIRouter(prefix="/classifier", tags=["classifier"])
classifier = SetFitClassifier()


class ClassifyRequest(BaseModel):
    incident_text: str = ""
    event_types: list[str] = []
    recent_log_lines: list[str] = []
    pod_status_reason: str = "None"
    termination_reason: str = "None"


@router.get("/health", response_model=HealthResponse)
async def health_check():
    return HealthResponse(
        status="ok",
        component="nlp-classifier",
        timestamp=datetime.now(timezone.utc),
    )


@router.post("/classify")
async def classify_incident(request: ClassifyRequest):
    """Classify an incident bundle."""
    # Build input text if not provided directly
    if request.incident_text:
        text = request.incident_text
    else:
        text = classifier.format_incident_for_classification(request.model_dump())

    result = classifier.classify(text)
    return result