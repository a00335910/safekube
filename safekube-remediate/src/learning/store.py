"""Learning Store - records outcomes and computes success metrics."""

import uuid
from datetime import datetime, timezone, timedelta
from sqlalchemy import select, func, and_, String, Float, DateTime, Text, JSON
from sqlalchemy.orm import Mapped, mapped_column
from src.common.database import Base, async_session
from src.common.logger import get_logger

logger = get_logger("learning.store")


class LearningRecord(Base):
    """Records the outcome of every remediation cycle."""
    __tablename__ = "learning_records"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    incident_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True)
    incident_type: Mapped[str] = mapped_column(String(50), nullable=False, index=True)
    root_cause: Mapped[str] = mapped_column(String(50), nullable=False, index=True)
    runbook_id: Mapped[str] = mapped_column(String(10), nullable=False, index=True)
    runbook_name: Mapped[str] = mapped_column(String(100), nullable=False)
    affected_service: Mapped[str] = mapped_column(String(255), nullable=False)
    namespace: Mapped[str] = mapped_column(String(255), nullable=False)

    # Scores
    classifier_confidence: Mapped[float] = mapped_column(Float, nullable=False)
    diagnosis_confidence: Mapped[float] = mapped_column(Float, nullable=False)
    risk_score: Mapped[float] = mapped_column(Float, nullable=False)
    risk_tier: Mapped[int] = mapped_column(nullable=False)

    # Outcome
    outcome: Mapped[str] = mapped_column(String(30), nullable=False)  # resolved, rolled_back, escalated, failed
    resolution_time_seconds: Mapped[float] = mapped_column(Float, nullable=True)
    verification_passed: Mapped[int] = mapped_column(nullable=True)
    verification_total: Mapped[int] = mapped_column(nullable=True)
    human_involved: Mapped[bool] = mapped_column(default=False)
    rollback_triggered: Mapped[bool] = mapped_column(default=False)

    # Metadata
    details: Mapped[dict] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))


class LearningStore:
    """Records outcomes and provides historical metrics for feedback loops."""

    async def record(
        self,
        incident_id: str,
        incident_type: str,
        root_cause: str,
        runbook_id: str,
        runbook_name: str,
        affected_service: str,
        namespace: str,
        classifier_confidence: float,
        diagnosis_confidence: float,
        risk_score: float,
        risk_tier: int,
        outcome: str,
        resolution_time_seconds: float = None,
        verification_passed: int = None,
        verification_total: int = None,
        human_involved: bool = False,
        rollback_triggered: bool = False,
        details: dict = None,
    ) -> str:
        """Record the outcome of a remediation cycle."""
        record = LearningRecord(
            incident_id=incident_id,
            incident_type=incident_type,
            root_cause=root_cause,
            runbook_id=runbook_id,
            runbook_name=runbook_name,
            affected_service=affected_service,
            namespace=namespace,
            classifier_confidence=classifier_confidence,
            diagnosis_confidence=diagnosis_confidence,
            risk_score=risk_score,
            risk_tier=risk_tier,
            outcome=outcome,
            resolution_time_seconds=resolution_time_seconds,
            verification_passed=verification_passed,
            verification_total=verification_total,
            human_involved=human_involved,
            rollback_triggered=rollback_triggered,
            details=details,
        )

        async with async_session() as session:
            session.add(record)
            await session.commit()

        logger.info(
            f"Recorded: {incident_type} + {runbook_id} -> {outcome} "
            f"(MTTR: {resolution_time_seconds:.0f}s)" if resolution_time_seconds else
            f"Recorded: {incident_type} + {runbook_id} -> {outcome}",
            extra={"incident_id": incident_id},
        )

        return record.id

    async def get_success_rate(self, incident_type: str = None, runbook_id: str = None) -> dict:
        """Get success rate, optionally filtered by type/runbook."""
        async with async_session() as session:
            query = select(
                LearningRecord.outcome,
                func.count(LearningRecord.id).label("count"),
            ).group_by(LearningRecord.outcome)

            if incident_type:
                query = query.where(LearningRecord.incident_type == incident_type)
            if runbook_id:
                query = query.where(LearningRecord.runbook_id == runbook_id)

            result = await session.execute(query)
            counts = {row.outcome: row.count for row in result}

        total = sum(counts.values())
        resolved = counts.get("resolved", 0)
        rate = resolved / total if total > 0 else 0.0

        return {
            "success_rate": round(rate, 4),
            "total": total,
            "resolved": resolved,
            "rolled_back": counts.get("rolled_back", 0),
            "escalated": counts.get("escalated", 0),
            "failed": counts.get("failed", 0),
        }

    async def get_historical_success(self, incident_type: str, runbook_id: str) -> float:
        """Get success rate for a specific type+runbook combo. Used by Risk Scorer."""
        stats = await self.get_success_rate(incident_type=incident_type, runbook_id=runbook_id)
        return stats["success_rate"]

    async def get_mttr_stats(self, incident_type: str = None) -> dict:
        """Get MTTR statistics."""
        async with async_session() as session:
            query = select(LearningRecord.resolution_time_seconds).where(
                and_(
                    LearningRecord.outcome == "resolved",
                    LearningRecord.resolution_time_seconds.isnot(None),
                )
            )
            if incident_type:
                query = query.where(LearningRecord.incident_type == incident_type)

            result = await session.execute(query)
            times = [row[0] for row in result]

        if not times:
            return {"mean": 0, "median": 0, "min": 0, "max": 0, "count": 0}

        times.sort()
        n = len(times)
        median = times[n // 2] if n % 2 == 1 else (times[n // 2 - 1] + times[n // 2]) / 2

        return {
            "mean": round(sum(times) / n, 1),
            "median": round(median, 1),
            "min": round(min(times), 1),
            "max": round(max(times), 1),
            "count": n,
        }

    async def get_overall_stats(self) -> dict:
        """Get comprehensive statistics across all records."""
        success = await self.get_success_rate()
        mttr = await self.get_mttr_stats()

        # Per incident type breakdown
        async with async_session() as session:
            from sqlalchemy import case, Integer
            result = await session.execute(
                select(
                    LearningRecord.incident_type,
                    func.count(LearningRecord.id).label("total"),
                    func.sum(case((LearningRecord.outcome == "resolved", 1), else_=0)).label("resolved"),
                ).group_by(LearningRecord.incident_type)
            )
            per_type = {}
            for row in result:
                total = row.total
                resolved = int(row.resolved or 0)
                per_type[row.incident_type] = {
                    "total": total,
                    "resolved": resolved,
                    "success_rate": round(resolved / total, 4) if total > 0 else 0,
                }

        return {
            "overall": success,
            "mttr": mttr,
            "per_incident_type": per_type,
        }