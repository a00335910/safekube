"""Watches Kubernetes events in real-time using the Watch API."""

import asyncio
from datetime import datetime, timezone
from kubernetes import client, config, watch
from src.common.logger import get_logger
from src.common.config import settings
from src.common.database import async_session
from src.common.models import RawTelemetry

logger = get_logger("telemetry.event_watcher")


class EventWatcher:
    """Streams K8s events and stores them as telemetry signals."""

    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.v1 = client.CoreV1Api()
        self.running = False
        self._seen_events: set = set()  # Track seen event UIDs to avoid duplicates

    def _get_service_name(self, name: str, kind: str) -> str:
        """Extract service/deployment name from object name."""
        if kind == "Pod" and "-" in name:
            parts = name.rsplit("-", 2)
            if len(parts) >= 3:
                return parts[0]
        return name

    async def _store_event(self, event_object):
        """Store a K8s event in the database."""
        obj = event_object
        involved = obj.involved_object

        # Deduplicate by UID + count
        event_key = f"{obj.metadata.uid}:{obj.count}"
        if event_key in self._seen_events:
            return
        self._seen_events.add(event_key)

        # Keep set from growing forever
        if len(self._seen_events) > 5000:
            self._seen_events = set(list(self._seen_events)[-2500:])

        service_name = self._get_service_name(involved.name or "unknown", involved.kind)

        telemetry = RawTelemetry(
            telemetry_type="k8s_event",
            source_service=service_name,
            source_pod=involved.name if involved.kind == "Pod" else None,
            namespace=obj.metadata.namespace or settings.target_namespace,
            payload={
                "event_type": obj.type,
                "reason": obj.reason,
                "message": obj.message,
                "kind": involved.kind,
                "involved_name": involved.name,
                "count": obj.count,
                "first_timestamp": obj.first_timestamp.isoformat() if obj.first_timestamp else None,
                "last_timestamp": obj.last_timestamp.isoformat() if obj.last_timestamp else None,
                "source_component": obj.source.component if obj.source else None,
            },
            raw_text=f"[{obj.type}] {obj.reason}: {obj.message}",
            timestamp=obj.last_timestamp or obj.metadata.creation_timestamp or datetime.now(timezone.utc),
        )

        async with async_session() as session:
            session.add(telemetry)
            await session.commit()

        logger.info(
            f"Event: [{obj.type}] {obj.reason} - {involved.name}",
            extra={"incident_id": None},
        )

    async def _poll_events(self):
        """Poll events instead of watching - more reliable on Windows."""
        loop = asyncio.get_event_loop()

        def _list_events():
            return self.v1.list_namespaced_event(namespace=settings.target_namespace)

        event_list = await loop.run_in_executor(None, _list_events)

        for event in event_list.items:
            try:
                await self._store_event(event)
            except Exception as e:
                logger.error(f"Error storing event: {e}", extra={"incident_id": None})

    async def watch_events(self):
        """Main event collection loop - polls every 5 seconds."""
        self.running = True
        logger.info("Starting event watcher (poll mode)", extra={"incident_id": None})

        while self.running:
            try:
                await self._poll_events()
            except Exception as e:
                logger.error(f"Event poll error: {e}, retrying in 5s...", extra={"incident_id": None})
            await asyncio.sleep(5)

    def stop(self):
        self.running = False