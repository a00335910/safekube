"""Incident Builder service - monitors telemetry and builds incident bundles."""

import asyncio
from datetime import datetime, timezone, timedelta
from sqlalchemy import select, and_
from src.common.logger import get_logger
from src.common.config import settings
from src.common.database import async_session, init_db, close_db
from src.common.models import RawTelemetry
from src.incident.trigger_detector import TriggerDetector
from src.incident.builder import IncidentBuilder

logger = get_logger("incident.main")


class IncidentMonitor:
    """Continuously monitors telemetry for incident triggers."""

    def __init__(self):
        self.trigger_detector = TriggerDetector()
        self.incident_builder = IncidentBuilder()
        self.running = False
        self._last_check_time: datetime = datetime.now(timezone.utc)

    async def check_new_telemetry(self):
        """Check for new telemetry signals since last check."""
        now = datetime.now(timezone.utc)

        async with async_session() as session:
            result = await session.execute(
                select(RawTelemetry).where(
                    and_(
                        RawTelemetry.collected_at >= self._last_check_time,
                        RawTelemetry.namespace == settings.target_namespace,
                    )
                ).order_by(RawTelemetry.timestamp)
            )
            new_signals = result.scalars().all()

        self._last_check_time = now

        for signal in new_signals:
            trigger_info = self.trigger_detector.check_signal(signal)
            if trigger_info:
                try:
                    bundle = await self.incident_builder.build_incident(trigger_info)
                    logger.info(
                        f"INCIDENT CREATED: {bundle.title}",
                        extra={"incident_id": bundle.id},
                    )
                except Exception as e:
                    logger.error(
                        f"Failed to build incident: {e}",
                        extra={"incident_id": None},
                    )

    async def monitor_loop(self):
        """Main monitoring loop."""
        self.running = True
        logger.info("Starting Incident Monitor...", extra={"incident_id": None})

        while self.running:
            try:
                await self.check_new_telemetry()
            except Exception as e:
                logger.error(f"Monitor error: {e}", extra={"incident_id": None})
            await asyncio.sleep(5)  # Check every 5 seconds

    def stop(self):
        self.running = False


async def main():
    """Start the Incident Builder service."""
    logger.info("Initializing Incident Builder service...", extra={"incident_id": None})
    await init_db()

    monitor = IncidentMonitor()

    try:
        await monitor.monitor_loop()
    except KeyboardInterrupt:
        monitor.stop()
    finally:
        await close_db()
        logger.info("Incident Builder shut down.", extra={"incident_id": None})


if __name__ == "__main__":
    asyncio.run(main())