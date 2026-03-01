"""Collects container logs from pods via the K8s API."""

import asyncio
from datetime import datetime, timezone
from kubernetes import client, config
from src.common.logger import get_logger
from src.common.config import settings
from src.common.database import async_session
from src.common.models import RawTelemetry

logger = get_logger("telemetry.log_collector")


class LogCollector:
    """Collects recent logs from pods and stores them as telemetry."""

    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.v1 = client.CoreV1Api()
        self.running = False
        self._last_timestamps: dict[str, str] = {}  # pod_name -> last log timestamp

    def _get_service_name(self, pod_name: str) -> str:
        parts = pod_name.rsplit("-", 2)
        if len(parts) >= 3:
            return parts[0]
        return pod_name

    async def collect_pod_logs(self, pod_name: str, namespace: str):
        """Collect recent logs from a specific pod."""
        loop = asyncio.get_event_loop()

        def _read_logs():
            try:
                return self.v1.read_namespaced_pod_log(
                    name=pod_name,
                    namespace=namespace,
                    tail_lines=settings.log_buffer_size,
                    timestamps=True,
                    since_seconds=30,  # Only logs from last 30 seconds
                )
            except client.exceptions.ApiException as e:
                if e.status == 400:  # Pod not ready yet
                    return None
                raise

        log_text = await loop.run_in_executor(None, _read_logs)

        if not log_text or log_text.strip() == "":
            return

        lines = log_text.strip().split("\n")

        # Check if we have new logs
        last_ts = self._last_timestamps.get(pod_name)
        if last_ts and lines and lines[-1].startswith(last_ts):
            return  # No new logs

        if lines:
            # Update last timestamp
            first_space = lines[-1].find(" ")
            if first_space > 0:
                self._last_timestamps[pod_name] = lines[-1][:first_space]

        # Look for error patterns
        error_lines = [l for l in lines if any(
            kw in l.lower() for kw in ["error", "fatal", "panic", "exception", "fail", "crash", "oom"]
        )]

        service_name = self._get_service_name(pod_name)

        telemetry = RawTelemetry(
            telemetry_type="container_log",
            source_service=service_name,
            source_pod=pod_name,
            namespace=namespace,
            payload={
                "total_lines": len(lines),
                "error_lines_count": len(error_lines),
                "error_lines": error_lines[:20],  # Cap at 20
                "last_20_lines": lines[-20:],
            },
            raw_text="\n".join(lines[-20:]),
            timestamp=datetime.now(timezone.utc),
        )

        if error_lines:  # Only store if there are errors (reduce noise)
            async with async_session() as session:
                session.add(telemetry)
                await session.commit()
                logger.info(
                    f"Collected {len(error_lines)} error lines from {pod_name}",
                    extra={"incident_id": None},
                )

    async def collect_all(self):
        """Collect logs from all pods in the target namespace."""
        loop = asyncio.get_event_loop()

        def _list_pods():
            return self.v1.list_namespaced_pod(namespace=settings.target_namespace)

        pod_list = await loop.run_in_executor(None, _list_pods)

        tasks = []
        for pod in pod_list.items:
            if pod.status.phase == "Running":
                tasks.append(self.collect_pod_logs(pod.metadata.name, pod.metadata.namespace))

        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def collect_loop(self):
        """Continuous collection loop - runs every 10 seconds."""
        self.running = True
        logger.info("Starting log collector", extra={"incident_id": None})

        while self.running:
            try:
                await self.collect_all()
            except Exception as e:
                logger.error(f"Log collection error: {e}", extra={"incident_id": None})
            await asyncio.sleep(10)

    def stop(self):
        self.running = False