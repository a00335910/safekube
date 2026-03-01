"""FastAPI router for telemetry service endpoints."""

from datetime import datetime, timezone
from fastapi import APIRouter, Query
from sqlalchemy import select, func
from src.common.database import async_session
from src.common.models import RawTelemetry
from src.common.schemas import HealthResponse

router = APIRouter(prefix="/telemetry", tags=["telemetry"])


@router.get("/health", response_model=HealthResponse)
async def health_check():
    return HealthResponse(
        status="ok",
        component="telemetry-collector",
        timestamp=datetime.now(timezone.utc),
    )


@router.get("/stats")
async def telemetry_stats():
    """Get count of telemetry signals by type."""
    async with async_session() as session:
        result = await session.execute(
            select(
                RawTelemetry.telemetry_type,
                func.count(RawTelemetry.id).label("count")
            ).group_by(RawTelemetry.telemetry_type)
        )
        stats = {row.telemetry_type: row.count for row in result}
    return {"telemetry_counts": stats, "timestamp": datetime.now(timezone.utc).isoformat()}


@router.get("/recent")
async def recent_telemetry(
    telemetry_type: str = Query(None),
    service: str = Query(None),
    limit: int = Query(20, le=100),
):
    """Get recent telemetry signals."""
    async with async_session() as session:
        query = select(RawTelemetry).order_by(RawTelemetry.timestamp.desc()).limit(limit)
        if telemetry_type:
            query = query.where(RawTelemetry.telemetry_type == telemetry_type)
        if service:
            query = query.where(RawTelemetry.source_service == service)
        result = await session.execute(query)
        rows = result.scalars().all()

    return {
        "signals": [
            {
                "id": r.id,
                "type": r.telemetry_type,
                "service": r.source_service,
                "pod": r.source_pod,
                "raw_text": r.raw_text,
                "timestamp": r.timestamp.isoformat(),
            }
            for r in rows
        ]
    }