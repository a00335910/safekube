"""Pre-execution snapshot capture and restoration."""

import asyncio
import json
from datetime import datetime, timezone
from kubernetes import client, config
from src.common.logger import get_logger
from src.common.database import async_session
from src.common.models import Base
from sqlalchemy import String, Text, DateTime
from sqlalchemy.orm import Mapped, mapped_column

logger = get_logger("executor.snapshot")


# Snapshot table - add to models later, inline for now
class ExecutionSnapshot(Base):
    __tablename__ = "execution_snapshots"

    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    incident_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True)
    target_service: Mapped[str] = mapped_column(String(255), nullable=False)
    namespace: Mapped[str] = mapped_column(String(255), nullable=False)
    snapshot_data: Mapped[str] = mapped_column(Text, nullable=False)  # JSON string
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))


class SnapshotManager:
    """Captures and restores pre-execution state."""

    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.apps_v1 = client.AppsV1Api()
        self.v1 = client.CoreV1Api()

    async def capture(self, incident_id: str, target_service: str, namespace: str) -> str:
        """Capture full state of the target deployment before execution."""
        import uuid
        loop = asyncio.get_event_loop()

        def _capture_state():
            dep = self.apps_v1.read_namespaced_deployment(target_service, namespace)
            container = dep.spec.template.spec.containers[0]
            limits = container.resources.limits or {}
            requests = container.resources.requests or {}

            return {
                "deployment_name": target_service,
                "namespace": namespace,
                "replicas": dep.spec.replicas,
                "image": container.image,
                "container_name": container.name,
                "memory_limit": limits.get("memory"),
                "memory_request": requests.get("memory"),
                "cpu_limit": limits.get("cpu"),
                "cpu_request": requests.get("cpu"),
                "env_vars": [
                    {"name": e.name, "value": e.value}
                    for e in (container.env or [])
                ] if container.env else [],
                "captured_at": datetime.now(timezone.utc).isoformat(),
            }

        state = await loop.run_in_executor(None, _capture_state)

        snapshot_id = str(uuid.uuid4())
        snapshot = ExecutionSnapshot(
            id=snapshot_id,
            incident_id=incident_id,
            target_service=target_service,
            namespace=namespace,
            snapshot_data=json.dumps(state),
        )

        async with async_session() as session:
            session.add(snapshot)
            await session.commit()

        logger.info(
            f"Snapshot captured: {snapshot_id} for {target_service}",
            extra={"incident_id": incident_id},
        )

        return snapshot_id

    async def restore(self, snapshot_id: str) -> dict:
        """Restore deployment to snapshot state."""
        from sqlalchemy import select as sa_select

        async with async_session() as session:
            result = await session.execute(
                sa_select(ExecutionSnapshot).where(ExecutionSnapshot.id == snapshot_id)
            )
            snapshot = result.scalar_one_or_none()

        if not snapshot:
            return {"success": False, "error": f"Snapshot {snapshot_id} not found"}

        state = json.loads(snapshot.snapshot_data)
        loop = asyncio.get_event_loop()

        def _restore():
            body = {
                "spec": {
                    "replicas": state["replicas"],
                    "template": {
                        "spec": {
                            "containers": [{
                                "name": state["container_name"],
                                "image": state["image"],
                                "resources": {
                                    "limits": {},
                                    "requests": {},
                                },
                            }]
                        }
                    }
                }
            }

            if state.get("memory_limit"):
                body["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"]["memory"] = state["memory_limit"]
            if state.get("memory_request"):
                body["spec"]["template"]["spec"]["containers"][0]["resources"]["requests"]["memory"] = state["memory_request"]
            if state.get("cpu_limit"):
                body["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"]["cpu"] = state["cpu_limit"]
            if state.get("cpu_request"):
                body["spec"]["template"]["spec"]["containers"][0]["resources"]["requests"]["cpu"] = state["cpu_request"]

            return self.apps_v1.patch_namespaced_deployment(
                state["deployment_name"], state["namespace"], body
            )

        logger.info(
            f"Restoring {state['deployment_name']} from snapshot {snapshot_id}",
            extra={"incident_id": snapshot.incident_id},
        )
        await loop.run_in_executor(None, _restore)

        return {
            "success": True,
            "snapshot_id": snapshot_id,
            "restored_state": state,
            "message": f"Restored {state['deployment_name']} to snapshot state",
        }