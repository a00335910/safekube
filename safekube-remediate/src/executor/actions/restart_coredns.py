"""RB-007: Restart CoreDNS."""

import asyncio
from kubernetes import client, config
from src.common.logger import get_logger

logger = get_logger("executor.actions.restart_coredns")


class RestartCoreDNSAction:
    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.apps_v1 = client.AppsV1Api()
        self.v1 = client.CoreV1Api()

    async def execute(self, **kwargs) -> dict:
        """Restart CoreDNS by scaling to 0 then back to 2."""
        loop = asyncio.get_event_loop()

        def _get_current_replicas():
            dep = self.apps_v1.read_namespaced_deployment("coredns", "kube-system")
            return dep.spec.replicas or 2

        current = await loop.run_in_executor(None, _get_current_replicas)

        # If already at 0, scale back up
        if current == 0:
            target = 2
        else:
            # Rolling restart by deleting pods
            def _delete_coredns_pods():
                pods = self.v1.list_namespaced_pod(
                    "kube-system", label_selector="k8s-app=kube-dns"
                )
                for pod in pods.items:
                    self.v1.delete_namespaced_pod(pod.metadata.name, "kube-system")
                return len(pods.items)

            count = await loop.run_in_executor(None, _delete_coredns_pods)

            logger.info(f"Restarted {count} CoreDNS pods", extra={"incident_id": None})
            return {
                "success": True,
                "action": "restart_coredns",
                "pods_restarted": count,
                "message": f"Restarted {count} CoreDNS pods",
            }

        # Scale back up if was at 0
        def _scale_up():
            body = {"spec": {"replicas": target}}
            return self.apps_v1.patch_namespaced_deployment("coredns", "kube-system", body)

        logger.info(f"Scaling CoreDNS from {current} to {target}", extra={"incident_id": None})
        await loop.run_in_executor(None, _scale_up)

        return {
            "success": True,
            "action": "restart_coredns",
            "previous_replicas": current,
            "new_replicas": target,
            "message": f"CoreDNS scaled from {current} to {target}",
        }