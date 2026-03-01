"""Feedback loops - pushes learning back into system components."""

from src.common.logger import get_logger
from src.learning.store import LearningStore

logger = get_logger("learning.feedback")


class FeedbackEngine:
    """Provides feedback data to improve other components."""

    def __init__(self):
        self.store = LearningStore()

    async def get_risk_adjustment(self, incident_type: str, runbook_id: str) -> float:
        """Get historical success rate for the Risk Scorer's Hsuccess factor."""
        rate = await self.store.get_historical_success(incident_type, runbook_id)
        logger.info(
            f"Hsuccess for {incident_type}+{runbook_id}: {rate:.4f}",
            extra={"incident_id": None},
        )
        return rate

    async def get_runbook_demotion_list(self, failure_threshold: float = 0.4) -> list[dict]:
        """Find runbooks that fail >40% of the time for specific root causes.

        Returns list of runbook+root_cause combinations to demote.
        """
        from sqlalchemy import select, func, and_, Float
        from src.common.database import async_session
        from src.learning.store import LearningRecord

        async with async_session() as session:
            from sqlalchemy import case
            result = await session.execute(
                select(
                    LearningRecord.runbook_id,
                    LearningRecord.root_cause,
                    func.count(LearningRecord.id).label("total"),
                    func.sum(case((LearningRecord.outcome == "resolved", 1), else_=0)).label("resolved"),
                ).group_by(
                    LearningRecord.runbook_id,
                    LearningRecord.root_cause,
                ).having(func.count(LearningRecord.id) >= 3)  # Minimum 3 attempts
            )

            demotions = []
            for row in result:
                total = row.total
                resolved = int(row.resolved or 0)
                failure_rate = 1 - (resolved / total) if total > 0 else 0

                if failure_rate > failure_threshold:
                    demotions.append({
                        "runbook_id": row.runbook_id,
                        "root_cause": row.root_cause,
                        "failure_rate": round(failure_rate, 4),
                        "total_attempts": total,
                        "resolved": resolved,
                    })
                    logger.warning(
                        f"DEMOTION: {row.runbook_id} for {row.root_cause} "
                        f"has {failure_rate:.1%} failure rate ({total} attempts)",
                        extra={"incident_id": None},
                    )

            return demotions

    async def get_retraining_candidates(self) -> dict:
        """Check if enough new verified incidents exist to retrain the classifier."""
        from sqlalchemy import select, func
        from src.common.database import async_session
        from src.learning.store import LearningRecord

        async with async_session() as session:
            result = await session.execute(
                select(
                    LearningRecord.incident_type,
                    func.count(LearningRecord.id).label("count"),
                ).where(
                    LearningRecord.outcome == "resolved"  # Only verified correct outcomes
                ).group_by(LearningRecord.incident_type)
            )

            per_type = {row.incident_type: row.count for row in result}

        total = sum(per_type.values())
        should_retrain = total >= 50  # Retrain threshold

        return {
            "should_retrain": should_retrain,
            "total_verified": total,
            "per_type": per_type,
            "threshold": 50,
        }