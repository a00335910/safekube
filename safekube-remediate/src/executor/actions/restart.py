"""RB-001: Restart Pod - deletes the affected pod to trigger fresh restart."""

import asyncio
from kubernetes import client, config
from src.common.logger import get_logger

logger = get_logger("executor.actions.restart")


class RestartAction:
    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.v1 = client.CoreV1Api()

    async def execute(self, target_service: str, namespace: str, pod_name: str = None, **kwargs) -> dict:
        """Delete the affected pod to trigger a restart."""
        loop = asyncio.get_event_loop()

        if not pod_name:
            # Find the pod for this service
            def _find_pod():
                pods = self.v1.list_namespaced_pod(
                    namespace=namespace,
                    label_selector=f"app={target_service}"
                )
                if pods.items:
                    return pods.items[0].metadata.name
                return None

            pod_name = await loop.run_in_executor(None, _find_pod)

        if not pod_name:
            return {"success": False, "error": f"No pod found for {target_service}"}

        def _delete_pod():
            return self.v1.delete_namespaced_pod(pod_name, namespace)

        logger.info(f"Restarting pod {pod_name}", extra={"incident_id": None})
        await loop.run_in_executor(None, _delete_pod)

        return {
            "success": True,
            "action": "restart",
            "pod_deleted": pod_name,
            "message": f"Pod {pod_name} deleted. K8s will create a replacement.",
        }