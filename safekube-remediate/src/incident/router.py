"""FastAPI router for incident service endpoints."""

from datetime import datetime, timezone
from fastapi import APIRouter, Query
from sqlalchemy import select, func
from src.common.database import async_session
from src.common.models import Incident
from src.common.schemas import HealthResponse

router = APIRouter(prefix="/incidents", tags=["incidents"])


@router.get("/health", response_model=HealthResponse)
async def health_check():
    return HealthResponse(
        status="ok",
        component="incident-builder",
        timestamp=datetime.now(timezone.utc),
    )


@router.get("/")
async def list_incidents(
    status: str = Query(None),
    service: str = Query(None),
    limit: int = Query(20, le=100),
):
    """List recent incidents."""
    async with async_session() as session:
        query = select(Incident).order_by(Incident.detected_at.desc()).limit(limit)
        if status:
            query = query.where(Incident.status == status)
        if service:
            query = query.where(Incident.affected_service == service)
        result = await session.execute(query)
        incidents = result.scalars().all()

    return {
        "incidents": [
            {
                "id": inc.id,
                "trigger_type": inc.trigger_type,
                "severity": inc.severity,
                "status": inc.status,
                "affected_service": inc.affected_service,
                "title": inc.title,
                "detected_at": inc.detected_at.isoformat(),
            }
            for inc in incidents
        ]
    }


@router.get("/{incident_id}")
async def get_incident(incident_id: str):
    """Get full incident details."""
    async with async_session() as session:
        result = await session.execute(
            select(Incident).where(Incident.id == incident_id)
        )
        incident = result.scalar_one_or_none()

    if not incident:
        return {"error": "Incident not found"}

    return {
        "id": incident.id,
        "trigger_type": incident.trigger_type,
        "severity": incident.severity,
        "status": incident.status,
        "affected_service": incident.affected_service,
        "affected_pod": incident.affected_pod,
        "title": incident.title,
        "description": incident.description,
        "correlated_signals": incident.correlated_signals,
        "deployment_context": incident.deployment_context,
        "related_services": incident.related_services,
        "timeline": incident.timeline,
        "detected_at": incident.detected_at.isoformat(),
    }