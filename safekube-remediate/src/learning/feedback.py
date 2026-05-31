"""Feedback loops - pushes learning back into system components."""

from src.common.logger import get_logger
from src.learning.store import LearningStore

logger = get_logger("learning.feedback")


class FeedbackEngine:
    """Provides feedback data to improve other components."""

    def __init__(self):
        self.store = LearningStore()

    async def get_risk_adjustment(self, incident_type: str, action_type: str) -> float:
        """Get historical success rate for the Risk Scorer's Hsuccess factor."""
        rate = await self.store.get_historical_success(incident_type, action_type)
        logger.info(
            f"Hsuccess for {incident_type}+{action_type}: {rate:.4f}",
            extra={"incident_id": None},
        )
        return rate

    async def get_action_failure_list(self, failure_threshold: float = 0.4) -> list[dict]:
        """Find action types that fail >40% of the time for specific fault types.

        Returns list of action_type+fault_type combinations with high failure rates.
        """
        from sqlalchemy import select, func, and_, case
        from src.common.database import async_session
        from src.learning.store import LearningRecord

        async with async_session() as session:
            result = await session.execute(
                select(
                    LearningRecord.action_type,
                    LearningRecord.root_cause,
                    func.count(LearningRecord.id).label("total"),
                    func.sum(case((LearningRecord.outcome == "resolved", 1), else_=0)).label("resolved"),
                ).group_by(
                    LearningRecord.action_type,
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
                        "action_type": row.action_type,
                        "root_cause": row.root_cause,
                        "failure_rate": round(failure_rate, 4),
                        "total_attempts": total,
                        "resolved": resolved,
                    })
                    logger.warning(
                        f"HIGH FAILURE: {row.action_type} for {row.root_cause} "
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
