"""RB-004: Increase Memory Limit."""

import asyncio
from kubernetes import client, config
from src.common.logger import get_logger

logger = get_logger("executor.actions.increase_memory")


def parse_memory(mem_str: str) -> int:
    """Parse K8s memory string to MiB."""
    if not mem_str:
        return 128
    mem_str = str(mem_str)
    if mem_str.endswith("Gi"):
        return int(mem_str[:-2]) * 1024
    elif mem_str.endswith("Mi"):
        return int(mem_str[:-2])
    elif mem_str.endswith("Ki"):
        return int(mem_str[:-2]) // 1024
    else:
        return int(mem_str) // (1024 * 1024)


class IncreaseMemoryAction:
    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.apps_v1 = client.AppsV1Api()

    async def execute(self, target_service: str, namespace: str, multiplier: int = 2, **kwargs) -> dict:
        """Double the memory limit and request."""
        loop = asyncio.get_event_loop()

        def _get_current():
            dep = self.apps_v1.read_namespaced_deployment(target_service, namespace)
            container = dep.spec.template.spec.containers[0]
            limits = container.resources.limits or {}
            requests = container.resources.requests or {}
            return {
                "limit": limits.get("memory", "128Mi"),
                "request": requests.get("memory", "64Mi"),
                "container_name": container.name,
            }

        current = await loop.run_in_executor(None, _get_current)
        current_limit_mib = parse_memory(current["limit"])
        current_request_mib = parse_memory(current["request"])

        new_limit = current_limit_mib * multiplier
        new_request = current_request_mib * multiplier

        def _patch():
            body = {
                "spec": {
                    "template": {
                        "spec": {
                            "containers": [{
                                "name": current["container_name"],
                                "resources": {
                                    "limits": {"memory": f"{new_limit}Mi"},
                                    "requests": {"memory": f"{new_request}Mi"},
                                }
                            }]
                        }
                    }
                }
            }
            return self.apps_v1.patch_namespaced_deployment(target_service, namespace, body)

        logger.info(
            f"Increasing memory for {target_service}: "
            f"limit {current['limit']} -> {new_limit}Mi, "
            f"request {current['request']} -> {new_request}Mi",
            extra={"incident_id": None},
        )
        await loop.run_in_executor(None, _patch)

        return {
            "success": True,
            "action": "increase_memory",
            "previous_limit": current["limit"],
            "new_limit": f"{new_limit}Mi",
            "previous_request": current["request"],
            "new_request": f"{new_request}Mi",
            "message": f"Memory increased: limit {current['limit']} -> {new_limit}Mi",
        }