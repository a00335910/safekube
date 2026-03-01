"""Assembles correlated signals into structured incident bundles."""

import uuid
from datetime import datetime, timezone
from src.common.logger import get_logger
from src.common.database import async_session
from src.common.models import Incident, IncidentSignal
from src.common.schemas import IncidentBundle
from src.incident.correlator import SignalCorrelator
from src.incident.dependency_graph import get_related_services, get_blast_radius
from src.telemetry.collectors.deployment_history import DeploymentHistoryCollector

logger = get_logger("incident.builder")


class IncidentBuilder:
    """Builds structured incident bundles from trigger + correlated signals."""

    def __init__(self):
        self.correlator = SignalCorrelator()
        self.deployment_collector = DeploymentHistoryCollector()

    async def build_incident(self, trigger_info: dict) -> IncidentBundle:
        """Build a complete incident bundle from a trigger.

        Steps:
        1. Correlate signals in the time window
        2. Fetch deployment context
        3. Assemble the bundle
        4. Persist to database
        """
        incident_id = str(uuid.uuid4())
        service = trigger_info["source_service"]
        namespace = trigger_info["namespace"]

        logger.info(
            f"Building incident {incident_id} for {service} ({trigger_info['trigger_type']})",
            extra={"incident_id": incident_id},
        )

        # Step 1: Correlate signals
        correlated = await self.correlator.correlate(trigger_info)

        # Step 2: Fetch deployment context
        deployment_context = None
        try:
            deployment_context = await self.deployment_collector.get_deployment_history(
                service, namespace
            )
        except Exception as e:
            logger.warning(
                f"Could not fetch deployment history for {service}: {e}",
                extra={"incident_id": incident_id},
            )

        # Step 3: Assemble the bundle
        related_services = get_related_services(service)
        blast_radius = get_blast_radius(service)

        title = self._generate_title(trigger_info, correlated)
        description = self._generate_description(trigger_info, correlated, deployment_context)

        bundle = IncidentBundle(
            id=incident_id,
            trigger_type=trigger_info["trigger_type"],
            severity=trigger_info["severity"],
            status="detected",
            affected_service=service,
            affected_pod=trigger_info.get("source_pod"),
            namespace=namespace,
            title=title,
            description=description,
            correlated_signals=[],  # Simplified - full data in DB
            deployment_context=deployment_context,
            related_services=related_services,
            timeline=correlated.get("timeline", []),
            recent_log_lines=correlated.get("recent_log_lines", []),
            event_types=correlated.get("event_types", []),
            pod_status_reason=correlated.get("pod_status_reason"),
            termination_reason=correlated.get("termination_reason"),
            detected_at=datetime.now(timezone.utc),
        )

        # Step 4: Persist to database
        await self._persist_incident(bundle, correlated, trigger_info)

        logger.info(
            f"Incident {incident_id} built: {title} "
            f"({correlated['total_signals']} signals, blast_radius={blast_radius})",
            extra={"incident_id": incident_id},
        )

        return bundle

    def _generate_title(self, trigger_info: dict, correlated: dict) -> str:
        """Generate a human-readable incident title."""
        trigger = trigger_info["trigger_type"].upper().replace("_", " ")
        service = trigger_info["source_service"]
        signals = correlated["total_signals"]
        return f"{trigger} on {service} ({signals} correlated signals)"

    def _generate_description(self, trigger_info: dict, correlated: dict, deployment_ctx: dict) -> str:
        """Generate a detailed incident description."""
        parts = [
            f"Incident triggered by {trigger_info['trigger_type']} on {trigger_info['source_service']}.",
            f"Severity: {trigger_info['severity']}.",
            f"Correlated signals: {correlated['total_signals']} "
            f"({correlated['affected_service_signals']} from affected service, "
            f"{correlated['related_service_signals']} from related services).",
        ]

        if correlated.get("pod_status_reason"):
            parts.append(f"Pod status reason: {correlated['pod_status_reason']}.")

        if correlated.get("termination_reason"):
            parts.append(f"Termination reason: {correlated['termination_reason']}.")

        if deployment_ctx:
            parts.append(f"Current image: {deployment_ctx.get('current_image', 'unknown')}.")
            parts.append(f"Memory limit: {deployment_ctx.get('current_memory_limit', 'unknown')}.")
            revisions = len(deployment_ctx.get("replicaset_history", []))
            parts.append(f"Deployment revisions: {revisions}.")

        return " ".join(parts)

    async def _persist_incident(self, bundle: IncidentBundle, correlated: dict, trigger_info: dict):
        """Save incident and signal links to the database."""
        incident = Incident(
            id=bundle.id,
            trigger_type=bundle.trigger_type,
            severity=bundle.severity,
            status=bundle.status,
            affected_service=bundle.affected_service,
            affected_pod=bundle.affected_pod,
            namespace=bundle.namespace,
            title=bundle.title,
            description=bundle.description,
            correlated_signals={
                "total": correlated["total_signals"],
                "events_count": len(correlated["events"]),
                "pod_statuses_count": len(correlated["pod_statuses"]),
                "logs_count": len(correlated["logs"]),
                "event_types": correlated.get("event_types", []),
                "pod_status_reason": correlated.get("pod_status_reason"),
                "termination_reason": correlated.get("termination_reason"),
            },
            deployment_context=bundle.deployment_context,
            related_services=bundle.related_services,
            timeline=bundle.timeline,
            detected_at=bundle.detected_at,
        )

        async with async_session() as session:
            session.add(incident)

            # Link the trigger signal
            trigger_signal_id = trigger_info.get("trigger_signal", {}).get("telemetry_id")
            if trigger_signal_id:
                link = IncidentSignal(
                    incident_id=bundle.id,
                    telemetry_id=trigger_signal_id,
                    relevance_score=1.0,
                    signal_role="trigger",
                )
                session.add(link)

            await session.commit()