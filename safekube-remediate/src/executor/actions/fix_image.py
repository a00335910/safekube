"""RB-006: Fix Image Tag - reverts to last known working image."""

import asyncio
from kubernetes import client, config
from src.common.logger import get_logger

logger = get_logger("executor.actions.fix_image")


class FixImageAction:
    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.apps_v1 = client.AppsV1Api()

    async def execute(self, target_service: str, namespace: str, snapshot: dict = None, **kwargs) -> dict:
        """Revert image to pre-incident version from snapshot."""
        loop = asyncio.get_event_loop()

        if snapshot and snapshot.get("image"):
            target_image = snapshot["image"]
        else:
            # Find previous RS image
            def _get_previous_image():
                rs_list = self.apps_v1.list_namespaced_replica_set(namespace)
                owned = []
                for rs in rs_list.items:
                    if rs.metadata.owner_references:
                        for ref in rs.metadata.owner_references:
                            if ref.kind == "Deployment" and ref.name == target_service:
                                rev = int(rs.metadata.annotations.get(
                                    "deployment.kubernetes.io/revision", "0"
                                )) if rs.metadata.annotations else 0
                                owned.append((rev, rs))
                owned.sort(key=lambda x: x[0], reverse=True)
                if len(owned) >= 2:
                    return owned[1][1].spec.template.spec.containers[0].image
                return None

            target_image = await loop.run_in_executor(None, _get_previous_image)

        if not target_image:
            return {"success": False, "error": "Could not determine previous image"}

        def _patch():
            dep = self.apps_v1.read_namespaced_deployment(target_service, namespace)
            container_name = dep.spec.template.spec.containers[0].name
            body = {
                "spec": {"template": {"spec": {"containers": [{
                    "name": container_name,
                    "image": target_image,
                }]}}}
            }
            return self.apps_v1.patch_namespaced_deployment(target_service, namespace, body)

        logger.info(f"Fixing image for {target_service} to {target_image}", extra={"incident_id": None})
        await loop.run_in_executor(None, _patch)

        return {
            "success": True,
            "action": "fix_image",
            "new_image": target_image,
            "message": f"Image fixed to {target_image}",
        }