"""Polls pod status every 5 seconds to detect state changes."""

import asyncio
from datetime import datetime, timezone
from kubernetes import client, config
from src.common.logger import get_logger
from src.common.config import settings
from src.common.database import async_session
from src.common.models import RawTelemetry

logger = get_logger("telemetry.pod_status_poller")


class PodStatusPoller:
    """Polls pod status and detects state transitions."""

    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.v1 = client.CoreV1Api()
        self.running = False
        self._previous_states: dict[str, str] = {}  # pod_name -> last_known_state

    def _get_pod_state(self, pod) -> dict:
        """Extract meaningful state from a pod object."""
        container_statuses = pod.status.container_statuses or []

        state_info = {
            "phase": pod.status.phase,
            "conditions": [],
            "containers": [],
            "restart_count": 0,
        }

        # Pod conditions
        if pod.status.conditions:
            for cond in pod.status.conditions:
                state_info["conditions"].append({
                    "type": cond.type,
                    "status": cond.status,
                    "reason": cond.reason,
                    "message": cond.message,
                })

        # Container states
        for cs in container_statuses:
            state_info["restart_count"] += cs.restart_count
            container_info = {
                "name": cs.name,
                "ready": cs.ready,
                "restart_count": cs.restart_count,
                "state": "unknown",
                "reason": None,
                "message": None,
            }

            if cs.state.running:
                container_info["state"] = "running"
            elif cs.state.waiting:
                container_info["state"] = "waiting"
                container_info["reason"] = cs.state.waiting.reason
                container_info["message"] = cs.state.waiting.message
            elif cs.state.terminated:
                container_info["state"] = "terminated"
                container_info["reason"] = cs.state.terminated.reason
                container_info["exit_code"] = cs.state.terminated.exit_code

            # Check last state for OOMKilled detection
            if cs.last_state and cs.last_state.terminated:
                container_info["last_termination_reason"] = cs.last_state.terminated.reason
                container_info["last_exit_code"] = cs.last_state.terminated.exit_code

            state_info["containers"].append(container_info)

        return state_info

    def _get_service_name(self, pod_name: str) -> str:
        """Extract service/deployment name from pod name."""
        parts = pod_name.rsplit("-", 2)
        if len(parts) >= 3:
            return parts[0]
        return pod_name

    def _compute_state_key(self, state_info: dict) -> str:
        """Compute a simple string key representing the current state."""
        parts = [state_info["phase"]]
        for c in state_info["containers"]:
            parts.append(f"{c['state']}:{c.get('reason', '')}:{c['restart_count']}")
        return "|".join(parts)

    async def _store_status(self, pod, state_info: dict, is_change: bool):
        """Store pod status as telemetry."""
        telemetry = RawTelemetry(
            telemetry_type="pod_status",
            source_service=self._get_service_name(pod.metadata.name),
            source_pod=pod.metadata.name,
            namespace=pod.metadata.namespace,
            payload={
                **state_info,
                "is_state_change": is_change,
                "pod_name": pod.metadata.name,
                "node_name": pod.spec.node_name,
            },
            raw_text=f"Pod {pod.metadata.name}: phase={state_info['phase']}, "
                     f"restarts={state_info['restart_count']}, "
                     f"containers={[c['state'] + ':' + str(c.get('reason', '')) for c in state_info['containers']]}",
            timestamp=datetime.now(timezone.utc),
        )

        async with async_session() as session:
            session.add(telemetry)
            await session.commit()

    async def poll_once(self):
        """Poll all pods once and detect state changes."""
        loop = asyncio.get_event_loop()

        def _list_pods():
            return self.v1.list_namespaced_pod(namespace=settings.target_namespace)

        pod_list = await loop.run_in_executor(None, _list_pods)

        for pod in pod_list.items:
            pod_name = pod.metadata.name
            state_info = self._get_pod_state(pod)
            state_key = self._compute_state_key(state_info)

            # Detect state change
            previous_key = self._previous_states.get(pod_name)
            is_change = previous_key is not None and previous_key != state_key
            self._previous_states[pod_name] = state_key

            # Store if it's a state change or if there's something unhealthy
            is_unhealthy = any(
                c["state"] != "running" or c.get("reason") in ["OOMKilled", "CrashLoopBackOff", "ImagePullBackOff"]
                for c in state_info["containers"]
            )

            if is_change or is_unhealthy:
                await self._store_status(pod, state_info, is_change)
                if is_change:
                    logger.info(
                        f"State change: {pod_name} -> {state_key}",
                        extra={"incident_id": None},
                    )

    async def poll_loop(self):
        """Continuous polling loop."""
        self.running = True
        logger.info("Starting pod status poller", extra={"incident_id": None})

        while self.running:
            try:
                await self.poll_once()
            except Exception as e:
                logger.error(f"Poll error: {e}", extra={"incident_id": None})
            await asyncio.sleep(settings.pod_status_poll_interval)

    def stop(self):
        self.running = False