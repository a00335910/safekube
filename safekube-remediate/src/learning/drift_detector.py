"""Drift Detector - monitors for degradation in system performance."""

from datetime import datetime, timezone, timedelta
from sqlalchemy import select, and_
from src.common.database import async_session
from src.common.logger import get_logger
from src.learning.store import LearningRecord

logger = get_logger("learning.drift_detector")


class DriftDetector:
    """Detects performance drift using a 30-day sliding window."""

    def __init__(self, window_days: int = 30, decay_factor: float = 0.5, threshold: float = 0.20):
        self.window_days = window_days
        self.decay_factor = decay_factor
        self.threshold = threshold  # Alert if success drops >20%

    async def check_drift(self) -> dict:
        """Check for performance drift across all metrics."""
        now = datetime.now(timezone.utc)
        window_start = now - timedelta(days=self.window_days)
        midpoint = now - timedelta(days=self.window_days // 2)

        async with async_session() as session:
            result = await session.execute(
                select(LearningRecord).where(
                    LearningRecord.created_at >= window_start
                ).order_by(LearningRecord.created_at)
            )
            records = result.scalars().all()

        if len(records) < 5:
            return {"drift_detected": False, "reason": "Insufficient data", "records": len(records)}

        # Split into recent and older halves
        older = [r for r in records if r.created_at < midpoint]
        recent = [r for r in records if r.created_at >= midpoint]

        if not older or not recent:
            return {"drift_detected": False, "reason": "Data only in one half of window", "records": len(records)}

        # Compute success rates with decay
        older_success = self._weighted_success_rate(older, now, decay=True)
        recent_success = self._weighted_success_rate(recent, now, decay=False)

        # Check for drift
        drift_amount = older_success - recent_success
        drift_detected = drift_amount > self.threshold

        # Classifier confidence drift
        older_conf = sum(r.classifier_confidence for r in older) / len(older)
        recent_conf = sum(r.classifier_confidence for r in recent) / len(recent)
        confidence_declining = (older_conf - recent_conf) > 0.1

        alerts = []
        if drift_detected:
            alerts.append({
                "type": "success_rate_drift",
                "message": f"Success rate dropped {drift_amount:.1%}: {older_success:.1%} -> {recent_success:.1%}",
                "severity": "high" if drift_amount > 0.3 else "medium",
            })

        if confidence_declining:
            alerts.append({
                "type": "classifier_confidence_drift",
                "message": f"Mean classifier confidence dropped: {older_conf:.3f} -> {recent_conf:.3f}. Consider retraining.",
                "severity": "medium",
            })

        result = {
            "drift_detected": drift_detected or confidence_declining,
            "success_rate": {"older": round(older_success, 4), "recent": round(recent_success, 4)},
            "classifier_confidence": {"older": round(older_conf, 4), "recent": round(recent_conf, 4)},
            "alerts": alerts,
            "records_analyzed": len(records),
            "window_days": self.window_days,
        }

        if alerts:
            for alert in alerts:
                logger.warning(f"DRIFT ALERT: {alert['message']}", extra={"incident_id": None})

        return result

    def _weighted_success_rate(self, records: list, now: datetime, decay: bool) -> float:
        """Compute weighted success rate with optional time decay."""
        if not records:
            return 0.0

        total_weight = 0.0
        weighted_success = 0.0

        for r in records:
            if decay:
                age_days = (now - r.created_at).total_seconds() / 86400
                weight = self.decay_factor ** (age_days / self.window_days)
            else:
                weight = 1.0

            total_weight += weight
            if r.outcome == "resolved":
                weighted_success += weight

        return weighted_success / total_weight if total_weight > 0 else 0.0