"""RB-008: Collect Diagnostics - no action, just gather data."""

import asyncio
from kubernetes import client, config
from src.common.logger import get_logger

logger = get_logger("executor.actions.collect_diagnostics")


class CollectDiagnosticsAction:
    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.v1 = client.CoreV1Api()
        self.apps_v1 = client.AppsV1Api()

    async def execute(self, target_service: str, namespace: str, **kwargs) -> dict:
        """Collect detailed diagnostics without making changes."""
        loop = asyncio.get_event_loop()

        def _collect():
            diagnostics = {"service": target_service, "namespace": namespace}

            # Pod details
            pods = self.v1.list_namespaced_pod(namespace, label_selector=f"app={target_service}")
            diagnostics["pods"] = []
            for pod in pods.items:
                pod_info = {
                    "name": pod.metadata.name,
                    "phase": pod.status.phase,
                    "node": pod.spec.node_name,
                    "restart_count": sum(
                        cs.restart_count for cs in (pod.status.container_statuses or [])
                    ),
                }
                diagnostics["pods"].append(pod_info)

            # Recent events
            events = self.v1.list_namespaced_event(namespace)
            diagnostics["recent_events"] = [
                {"reason": e.reason, "message": e.message, "type": e.type}
                for e in events.items[-10:]
                if e.involved_object.name and target_service in e.involved_object.name
            ]

            # Deployment info
            try:
                dep = self.apps_v1.read_namespaced_deployment(target_service, namespace)
                diagnostics["deployment"] = {
                    "replicas": dep.spec.replicas,
                    "ready": dep.status.ready_replicas,
                    "image": dep.spec.template.spec.containers[0].image,
                }
            except Exception:
                diagnostics["deployment"] = None

            return diagnostics

        logger.info(f"Collecting diagnostics for {target_service}", extra={"incident_id": None})
        diagnostics = await loop.run_in_executor(None, _collect)

        return {
            "success": True,
            "action": "collect_diagnostics",
            "diagnostics": diagnostics,
            "message": f"Diagnostics collected for {target_service}. No changes made.",
        }