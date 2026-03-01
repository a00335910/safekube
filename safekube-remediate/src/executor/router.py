"""FastAPI router for executor service."""

from datetime import datetime, timezone
from fastapi import APIRouter
from src.common.schemas import HealthResponse

router = APIRouter(prefix="/executor", tags=["executor"])


@router.get("/health", response_model=HealthResponse)
async def health_check():
    return HealthResponse(
        status="ok",
        component="executor",
        timestamp=datetime.now(timezone.utc),
    )