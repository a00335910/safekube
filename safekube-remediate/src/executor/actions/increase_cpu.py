"""RB-005: Increase CPU Limit."""

import asyncio
from kubernetes import client, config
from src.common.logger import get_logger

logger = get_logger("executor.actions.increase_cpu")


def parse_cpu(cpu_str: str) -> int:
    """Parse K8s CPU string to millicores."""
    if not cpu_str:
        return 200
    cpu_str = str(cpu_str)
    if cpu_str.endswith("m"):
        return int(cpu_str[:-1])
    else:
        return int(float(cpu_str) * 1000)


class IncreaseCPUAction:
    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.apps_v1 = client.AppsV1Api()

    async def execute(self, target_service: str, namespace: str, multiplier: int = 2, **kwargs) -> dict:
        """Double the CPU limit and request."""
        loop = asyncio.get_event_loop()

        def _get_current():
            dep = self.apps_v1.read_namespaced_deployment(target_service, namespace)
            container = dep.spec.template.spec.containers[0]
            limits = container.resources.limits or {}
            requests = container.resources.requests or {}
            return {
                "limit": limits.get("cpu", "200m"),
                "request": requests.get("cpu", "100m"),
                "container_name": container.name,
            }

        current = await loop.run_in_executor(None, _get_current)
        current_limit_m = parse_cpu(current["limit"])
        current_request_m = parse_cpu(current["request"])

        new_limit = current_limit_m * multiplier
        new_request = current_request_m * multiplier

        def _patch():
            body = {
                "spec": {
                    "template": {
                        "spec": {
                            "containers": [{
                                "name": current["container_name"],
                                "resources": {
                                    "limits": {"cpu": f"{new_limit}m"},
                                    "requests": {"cpu": f"{new_request}m"},
                                }
                            }]
                        }
                    }
                }
            }
            return self.apps_v1.patch_namespaced_deployment(target_service, namespace, body)

        logger.info(
            f"Increasing CPU for {target_service}: limit {current['limit']} -> {new_limit}m",
            extra={"incident_id": None},
        )
        await loop.run_in_executor(None, _patch)

        return {
            "success": True,
            "action": "increase_cpu",
            "previous_limit": current["limit"],
            "new_limit": f"{new_limit}m",
            "message": f"CPU increased: limit {current['limit']} -> {new_limit}m",
        }