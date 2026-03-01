"""FastAPI router for explainability service."""

from datetime import datetime, timezone
from fastapi import APIRouter
from sqlalchemy import select
from src.common.database import async_session
from src.common.schemas import HealthResponse
from src.explainability.generator import Explanation

router = APIRouter(prefix="/explain", tags=["explainability"])


@router.get("/health", response_model=HealthResponse)
async def health_check():
    return HealthResponse(status="ok", component="explainability", timestamp=datetime.now(timezone.utc))


@router.get("/{incident_id}")
async def get_explanation(incident_id: str):
    async with async_session() as session:
        result = await session.execute(
            select(Explanation).where(Explanation.incident_id == incident_id)
        )
        explanation = result.scalar_one_or_none()

    if not explanation:
        return {"error": "Explanation not found"}

    return {
        "incident_id": explanation.incident_id,
        "phases": explanation.phases,
        "summary": explanation.summary,
        "created_at": explanation.created_at.isoformat(),
    }


@router.get("/")
async def list_explanations():
    async with async_session() as session:
        result = await session.execute(
            select(Explanation).order_by(Explanation.created_at.desc()).limit(20)
        )
        explanations = result.scalars().all()

    return {
        "explanations": [
            {
                "incident_id": e.incident_id,
                "summary": e.summary,
                "created_at": e.created_at.isoformat(),
            }
            for e in explanations
        ]
    }