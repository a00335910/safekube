"""Correlates telemetry signals within a time window around a trigger."""

from datetime import datetime, timezone, timedelta
from sqlalchemy import select, and_
from src.common.logger import get_logger
from src.common.config import settings
from src.common.database import async_session
from src.common.models import RawTelemetry
from src.incident.dependency_graph import get_related_services

logger = get_logger("incident.correlator")


class SignalCorrelator:
    """Gathers correlated signals from the time window around a trigger."""

    async def correlate(self, trigger_info: dict) -> dict:
        """Given a trigger, gather all related signals.

        1. Temporal correlation: signals in the 15-min window
        2. Service dependency: signals from related services
        3. Separate by type for easy consumption
        """
        service = trigger_info["source_service"]
        trigger_time_str = trigger_info["detected_at"]
        trigger_time = datetime.fromisoformat(trigger_time_str)
        namespace = trigger_info["namespace"]

        window_minutes = settings.correlation_window_minutes
        window_start = trigger_time - timedelta(minutes=window_minutes)
        window_end = trigger_time + timedelta(minutes=2)  # Small future buffer

        # Get related services via BFS
        related_services = get_related_services(service, depth=settings.bfs_depth)
        all_services = [service] + related_services

        logger.info(
            f"Correlating signals for {service}, window={window_minutes}min, "
            f"related_services={related_services}",
            extra={"incident_id": None},
        )

        # Query all signals in the window for affected + related services
        async with async_session() as session:
            result = await session.execute(
                select(RawTelemetry).where(
                    and_(
                        RawTelemetry.namespace == namespace,
                        RawTelemetry.source_service.in_(all_services),
                        RawTelemetry.timestamp >= window_start,
                        RawTelemetry.timestamp <= window_end,
                    )
                ).order_by(RawTelemetry.timestamp)
            )
            signals = result.scalars().all()

        # Organize signals by type and service
        correlated = {
            "total_signals": len(signals),
            "affected_service_signals": 0,
            "related_service_signals": 0,
            "events": [],
            "pod_statuses": [],
            "logs": [],
            "metrics": [],
            "deployment_history": [],
        }

        event_types = set()
        log_lines = []
        pod_status_reason = None
        termination_reason = None

        for signal in signals:
            is_primary = signal.source_service == service

            if is_primary:
                correlated["affected_service_signals"] += 1
            else:
                correlated["related_service_signals"] += 1

            signal_summary = {
                "id": signal.id,
                "type": signal.telemetry_type,
                "service": signal.source_service,
                "pod": signal.source_pod,
                "raw_text": signal.raw_text,
                "timestamp": signal.timestamp.isoformat(),
                "is_primary_service": is_primary,
            }

            if signal.telemetry_type == "k8s_event":
                correlated["events"].append(signal_summary)
                event_types.add(signal.payload.get("reason", ""))

            elif signal.telemetry_type == "pod_status":
                correlated["pod_statuses"].append(signal_summary)
                # Extract status reasons from primary service
                if is_primary:
                    for c in signal.payload.get("containers", []):
                        if c.get("reason"):
                            pod_status_reason = c["reason"]
                        if c.get("last_termination_reason"):
                            termination_reason = c["last_termination_reason"]

            elif signal.telemetry_type == "container_log":
                correlated["logs"].append(signal_summary)
                if is_primary:
                    log_lines.extend(signal.payload.get("last_20_lines", []))

            elif signal.telemetry_type == "resource_metrics":
                correlated["metrics"].append(signal_summary)

            elif signal.telemetry_type == "deployment_history":
                correlated["deployment_history"].append(signal_summary)

        # Build timeline
        timeline = []
        for signal in signals:
            timeline.append({
                "timestamp": signal.timestamp.isoformat(),
                "type": signal.telemetry_type,
                "service": signal.source_service,
                "summary": signal.raw_text[:200] if signal.raw_text else "",
            })

        correlated["timeline"] = timeline
        correlated["event_types"] = list(event_types)
        correlated["recent_log_lines"] = log_lines[-20:]  # Last 20 lines
        correlated["pod_status_reason"] = pod_status_reason
        correlated["termination_reason"] = termination_reason

        logger.info(
            f"Correlated {len(signals)} signals: {correlated['affected_service_signals']} primary, "
            f"{correlated['related_service_signals']} related",
            extra={"incident_id": None},
        )

        return correlated