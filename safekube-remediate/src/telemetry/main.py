"""Telemetry Collector service - runs all collectors concurrently."""

import asyncio
import signal
from src.common.logger import get_logger
from src.common.database import init_db, close_db
from src.telemetry.collectors.event_watcher import EventWatcher
from src.telemetry.collectors.pod_status_poller import PodStatusPoller
from src.telemetry.collectors.log_collector import LogCollector
from src.telemetry.collectors.metrics_collector import MetricsCollector

logger = get_logger("telemetry.main")


async def main():
    """Start all telemetry collectors."""
    logger.info("Initializing Telemetry Collector service...", extra={"incident_id": None})

    # Initialize database
    await init_db()

    # Create collectors
    event_watcher = EventWatcher()
    pod_poller = PodStatusPoller()
    log_collector = LogCollector()
    metrics_collector = MetricsCollector()

    # Handle shutdown
    shutdown_event = asyncio.Event()

    def handle_shutdown():
        logger.info("Shutdown signal received...", extra={"incident_id": None})
        event_watcher.stop()
        pod_poller.stop()
        log_collector.stop()
        metrics_collector.stop()
        shutdown_event.set()

    # Register signal handlers (works on Unix; on Windows Ctrl+C works)
    try:
        loop = asyncio.get_event_loop()
        loop.add_signal_handler(signal.SIGTERM, handle_shutdown)
        loop.add_signal_handler(signal.SIGINT, handle_shutdown)
    except NotImplementedError:
        pass  # Windows doesn't support add_signal_handler

    logger.info("Starting all collectors...", extra={"incident_id": None})

    # Run all collectors concurrently
    try:
        await asyncio.gather(
            event_watcher.watch_events(),
            pod_poller.poll_loop(),
            log_collector.collect_loop(),
            metrics_collector.collect_loop(),
            shutdown_event.wait(),
        )
    except KeyboardInterrupt:
        handle_shutdown()
    finally:
        await close_db()
        logger.info("Telemetry Collector shut down.", extra={"incident_id": None})


if __name__ == "__main__":
    asyncio.run(main())