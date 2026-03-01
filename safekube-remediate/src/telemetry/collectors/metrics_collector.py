"""Collects resource metrics (CPU/memory) from the Metrics API."""

import asyncio
from datetime import datetime, timezone
from kubernetes import client, config
from src.common.logger import get_logger
from src.common.config import settings
from src.common.database import async_session
from src.common.models import RawTelemetry

logger = get_logger("telemetry.metrics_collector")


class MetricsCollector:
    """Collects CPU and memory usage via the K8s Metrics API."""

    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.custom_api = client.CustomObjectsApi()
        self.running = False
        self._metrics_available = None  # Will be set on first attempt

    async def _check_metrics_server(self) -> bool:
        """Check if metrics-server is available in the cluster."""
        loop = asyncio.get_event_loop()
        try:
            def _check():
                return self.custom_api.list_namespaced_custom_object(
                    group="metrics.k8s.io",
                    version="v1beta1",
                    namespace=settings.target_namespace,
                    plural="pods",
                )
            await loop.run_in_executor(None, _check)
            return True
        except client.exceptions.ApiException:
            return False

    def _parse_cpu(self, cpu_str: str) -> float:
        """Parse CPU string to millicores."""
        if cpu_str.endswith("n"):
            return int(cpu_str[:-1]) / 1_000_000
        elif cpu_str.endswith("m"):
            return int(cpu_str[:-1])
        else:
            return int(cpu_str) * 1000

    def _parse_memory(self, mem_str: str) -> float:
        """Parse memory string to MiB."""
        if mem_str.endswith("Ki"):
            return int(mem_str[:-2]) / 1024
        elif mem_str.endswith("Mi"):
            return int(mem_str[:-2])
        elif mem_str.endswith("Gi"):
            return int(mem_str[:-2]) * 1024
        else:
            return int(mem_str) / (1024 * 1024)

    def _get_service_name(self, pod_name: str) -> str:
        parts = pod_name.rsplit("-", 2)
        if len(parts) >= 3:
            return parts[0]
        return pod_name

    async def collect_metrics(self):
        """Collect resource metrics for all pods."""
        if self._metrics_available is None:
            self._metrics_available = await self._check_metrics_server()
            if not self._metrics_available:
                logger.warning("Metrics server not available. Install with: kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml", extra={"incident_id": None})
                return

        if not self._metrics_available:
            return

        loop = asyncio.get_event_loop()

        def _get_metrics():
            return self.custom_api.list_namespaced_custom_object(
                group="metrics.k8s.io",
                version="v1beta1",
                namespace=settings.target_namespace,
                plural="pods",
            )

        try:
            metrics = await loop.run_in_executor(None, _get_metrics)
        except client.exceptions.ApiException as e:
            logger.error(f"Metrics API error: {e}", extra={"incident_id": None})
            self._metrics_available = False
            return

        for pod_metrics in metrics.get("items", []):
            pod_name = pod_metrics["metadata"]["name"]
            service_name = self._get_service_name(pod_name)

            containers_metrics = []
            for container in pod_metrics.get("containers", []):
                usage = container.get("usage", {})
                containers_metrics.append({
                    "name": container["name"],
                    "cpu_millicores": self._parse_cpu(usage.get("cpu", "0")),
                    "memory_mib": self._parse_memory(usage.get("memory", "0")),
                })

            telemetry = RawTelemetry(
                telemetry_type="resource_metrics",
                source_service=service_name,
                source_pod=pod_name,
                namespace=settings.target_namespace,
                payload={
                    "pod_name": pod_name,
                    "containers": containers_metrics,
                    "total_cpu_millicores": sum(c["cpu_millicores"] for c in containers_metrics),
                    "total_memory_mib": sum(c["memory_mib"] for c in containers_metrics),
                },
                raw_text=f"Pod {pod_name}: CPU={sum(c['cpu_millicores'] for c in containers_metrics):.0f}m, "
                         f"Memory={sum(c['memory_mib'] for c in containers_metrics):.0f}Mi",
                timestamp=datetime.now(timezone.utc),
            )

            async with async_session() as session:
                session.add(telemetry)
                await session.commit()

    async def collect_loop(self):
        """Continuous collection loop."""
        self.running = True
        logger.info("Starting metrics collector", extra={"incident_id": None})

        while self.running:
            try:
                await self.collect_metrics()
            except Exception as e:
                logger.error(f"Metrics collection error: {e}", extra={"incident_id": None})
            await asyncio.sleep(settings.metrics_poll_interval)

    def stop(self):
        self.running = False