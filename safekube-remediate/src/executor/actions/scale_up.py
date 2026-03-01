"""RB-003: Scale Up Replicas."""

import asyncio
from kubernetes import client, config
from src.common.logger import get_logger

logger = get_logger("executor.actions.scale_up")


class ScaleUpAction:
    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.apps_v1 = client.AppsV1Api()

    async def execute(self, target_service: str, namespace: str, increment: int = 1, **kwargs) -> dict:
        """Increase replica count."""
        loop = asyncio.get_event_loop()

        def _get_current():
            dep = self.apps_v1.read_namespaced_deployment(target_service, namespace)
            return dep.spec.replicas or 1

        current = await loop.run_in_executor(None, _get_current)
        new_count = current + increment

        def _scale():
            body = {"spec": {"replicas": new_count}}
            return self.apps_v1.patch_namespaced_deployment(target_service, namespace, body)

        logger.info(f"Scaling {target_service} from {current} to {new_count}", extra={"incident_id": None})
        await loop.run_in_executor(None, _scale)

        return {
            "success": True,
            "action": "scale_up",
            "previous_replicas": current,
            "new_replicas": new_count,
            "message": f"Scaled {target_service} from {current} to {new_count} replicas",
        }