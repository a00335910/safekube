"""Fetches deployment history and recent rollout information."""

import asyncio
from datetime import datetime, timezone
from kubernetes import client, config
from src.common.logger import get_logger
from src.common.config import settings
from src.common.database import async_session
from src.common.models import RawTelemetry

logger = get_logger("telemetry.deployment_history")


class DeploymentHistoryCollector:
    """Fetches deployment rollout history on demand."""

    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.apps_v1 = client.AppsV1Api()

    async def get_deployment_history(self, deployment_name: str, namespace: str = None) -> dict:
        """Fetch deployment details and recent ReplicaSet history."""
        namespace = namespace or settings.target_namespace
        loop = asyncio.get_event_loop()

        # Get current deployment
        def _get_deployment():
            return self.apps_v1.read_namespaced_deployment(deployment_name, namespace)

        def _list_replicasets():
            return self.apps_v1.list_namespaced_replica_set(namespace)

        deployment = await loop.run_in_executor(None, _get_deployment)
        rs_list = await loop.run_in_executor(None, _list_replicasets)

        # Find ReplicaSets owned by this deployment
        owned_rs = []
        for rs in rs_list.items:
            if rs.metadata.owner_references:
                for ref in rs.metadata.owner_references:
                    if ref.kind == "Deployment" and ref.name == deployment_name:
                        owned_rs.append({
                            "name": rs.metadata.name,
                            "replicas": rs.status.replicas or 0,
                            "ready_replicas": rs.status.ready_replicas or 0,
                            "created_at": rs.metadata.creation_timestamp.isoformat() if rs.metadata.creation_timestamp else None,
                            "revision": rs.metadata.annotations.get("deployment.kubernetes.io/revision", "unknown") if rs.metadata.annotations else "unknown",
                            "image": rs.spec.template.spec.containers[0].image if rs.spec.template.spec.containers else "unknown",
                        })

        # Sort by revision (most recent first)
        owned_rs.sort(key=lambda x: x.get("revision", "0"), reverse=True)

        history = {
            "deployment_name": deployment_name,
            "namespace": namespace,
            "current_replicas": deployment.spec.replicas,
            "ready_replicas": deployment.status.ready_replicas or 0,
            "updated_replicas": deployment.status.updated_replicas or 0,
            "current_image": deployment.spec.template.spec.containers[0].image if deployment.spec.template.spec.containers else "unknown",
            "current_memory_limit": None,
            "current_cpu_limit": None,
            "strategy": deployment.spec.strategy.type if deployment.spec.strategy else "unknown",
            "replicaset_history": owned_rs[:5],  # Last 5 revisions
            "conditions": [],
        }

        # Resource limits
        containers = deployment.spec.template.spec.containers
        if containers and containers[0].resources:
            limits = containers[0].resources.limits
            if limits:
                history["current_memory_limit"] = limits.get("memory")
                history["current_cpu_limit"] = limits.get("cpu")

        # Deployment conditions
        if deployment.status.conditions:
            for cond in deployment.status.conditions:
                history["conditions"].append({
                    "type": cond.type,
                    "status": cond.status,
                    "reason": cond.reason,
                    "message": cond.message,
                    "last_transition": cond.last_transition_time.isoformat() if cond.last_transition_time else None,
                })

        return history

    async def collect_and_store(self, deployment_name: str, namespace: str = None):
        """Fetch deployment history and store as telemetry."""
        namespace = namespace or settings.target_namespace
        history = await self.get_deployment_history(deployment_name, namespace)

        telemetry = RawTelemetry(
            telemetry_type="deployment_history",
            source_service=deployment_name,
            source_pod=None,
            namespace=namespace,
            payload=history,
            raw_text=f"Deployment {deployment_name}: image={history['current_image']}, "
                     f"replicas={history['current_replicas']}, revisions={len(history['replicaset_history'])}",
            timestamp=datetime.now(timezone.utc),
        )

        async with async_session() as session:
            session.add(telemetry)
            await session.commit()

        logger.info(f"Collected deployment history for {deployment_name}", extra={"incident_id": None})
        return history