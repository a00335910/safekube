"""RB-002: Rollback Deployment - rolls back to previous revision."""

import asyncio
import json
from kubernetes import client, config
from src.common.logger import get_logger

logger = get_logger("executor.actions.rollback_deploy")


class RollbackDeployAction:
    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.apps_v1 = client.AppsV1Api()

    async def execute(self, target_service: str, namespace: str, **kwargs) -> dict:
        """Roll back deployment to previous revision."""
        loop = asyncio.get_event_loop()

        # Find the previous ReplicaSet revision
        def _get_previous_revision():
            rs_list = self.apps_v1.list_namespaced_replica_set(namespace)
            owned = []
            for rs in rs_list.items:
                if rs.metadata.owner_references:
                    for ref in rs.metadata.owner_references:
                        if ref.kind == "Deployment" and ref.name == target_service:
                            revision = int(rs.metadata.annotations.get(
                                "deployment.kubernetes.io/revision", "0"
                            )) if rs.metadata.annotations else 0
                            owned.append((revision, rs))

            owned.sort(key=lambda x: x[0], reverse=True)
            if len(owned) >= 2:
                return owned[1][1]  # Second most recent = previous
            return None

        previous_rs = await loop.run_in_executor(None, _get_previous_revision)

        if not previous_rs:
            return {"success": False, "error": f"No previous revision found for {target_service}"}

        # Patch deployment with previous RS's template
        previous_image = previous_rs.spec.template.spec.containers[0].image

        def _patch_deployment():
            body = {
                "spec": {
                    "template": {
                        "spec": {
                            "containers": [{
                                "name": previous_rs.spec.template.spec.containers[0].name,
                                "image": previous_image,
                            }]
                        }
                    }
                }
            }
            return self.apps_v1.patch_namespaced_deployment(target_service, namespace, body)

        logger.info(f"Rolling back {target_service} to image {previous_image}", extra={"incident_id": None})
        await loop.run_in_executor(None, _patch_deployment)

        return {
            "success": True,
            "action": "rollback",
            "previous_image": previous_image,
            "message": f"Rolled back {target_service} to {previous_image}",
        }