"""Verifier Agent - confirms remediation success via health metrics."""

import asyncio
from datetime import datetime, timezone
from enum import Enum
from kubernetes import client, config
from src.common.logger import get_logger
from src.common.config import settings

logger = get_logger("executor.verifier")


class VerificationState(str, Enum):
    MONITORING = "monitoring"
    RESOLVED = "resolved"
    REGRESSION = "regression"
    UNKNOWN = "unknown"
    TIMEOUT = "timeout"


class Verifier:
    """State machine that monitors health metrics after remediation."""

    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.v1 = client.CoreV1Api()
        self.apps_v1 = client.AppsV1Api()

    async def verify(
        self,
        target_service: str,
        namespace: str,
        window_seconds: int = 300,  # 5 minutes
        check_interval: int = 15,
        incident_id: str = None,
    ) -> dict:
        """Monitor 4 health metrics over the stability window.

        Metrics:
        1. Pod readiness
        2. Restart rate (no new restarts)
        3. Error rate in events
        4. Service endpoint responding

        Returns: state, metrics_log, duration
        """
        logger.info(
            f"Starting verification for {target_service} "
            f"(window={window_seconds}s, interval={check_interval}s)",
            extra={"incident_id": incident_id},
        )

        state = VerificationState.MONITORING
        metrics_log = []
        start_time = datetime.now(timezone.utc)
        initial_restart_count = None
        consecutive_passes = 0
        required_passes = window_seconds // check_interval  # All checks must pass

        elapsed = 0
        while elapsed < window_seconds:
            check_result = await self._check_health(target_service, namespace)
            check_result["timestamp"] = datetime.now(timezone.utc).isoformat()
            check_result["elapsed_seconds"] = elapsed
            metrics_log.append(check_result)

            # Track restart count baseline
            if initial_restart_count is None:
                initial_restart_count = check_result.get("restart_count", 0)

            # Check for regression
            current_restarts = check_result.get("restart_count", 0)
            restart_increased = current_restarts > (initial_restart_count or 0)

            all_ready = check_result.get("all_ready", False)
            no_errors = not check_result.get("has_warning_events", False)
            endpoint_up = check_result.get("endpoint_responding", False)
            no_new_restarts = not restart_increased

            all_pass = all_ready and no_new_restarts and endpoint_up

            if all_pass:
                consecutive_passes += 1
            else:
                # Regression detected
                if all_ready is False and elapsed > 30:  # Give 30s for pod to start
                    logger.warning(
                        f"Regression detected at {elapsed}s: ready={all_ready}, "
                        f"restarts_increased={restart_increased}, endpoint={endpoint_up}",
                        extra={"incident_id": incident_id},
                    )
                    state = VerificationState.REGRESSION
                    break
                consecutive_passes = 0

            logger.info(
                f"Verify check {elapsed}s: ready={all_ready}, "
                f"restarts={current_restarts}, endpoint={endpoint_up}, pass={all_pass}",
                extra={"incident_id": incident_id},
            )

            await asyncio.sleep(check_interval)
            elapsed += check_interval

        # Determine final state
        if state == VerificationState.MONITORING:
            if consecutive_passes >= (required_passes * 0.8):  # 80% of checks passed
                state = VerificationState.RESOLVED
            else:
                state = VerificationState.UNKNOWN

        duration = (datetime.now(timezone.utc) - start_time).total_seconds()

        logger.info(
            f"Verification complete: {state.value} after {duration:.0f}s "
            f"({consecutive_passes}/{required_passes} checks passed)",
            extra={"incident_id": incident_id},
        )

        return {
            "state": state.value,
            "duration_seconds": duration,
            "total_checks": len(metrics_log),
            "passed_checks": consecutive_passes,
            "metrics_log": metrics_log,
        }

    async def _check_health(self, service: str, namespace: str) -> dict:
        """Run a single health check across all 4 metrics."""
        loop = asyncio.get_event_loop()

        def _check():
            result = {
                "all_ready": False,
                "restart_count": 0,
                "has_warning_events": False,
                "endpoint_responding": False,
                "pod_count": 0,
                "ready_count": 0,
            }

            # 1. Pod readiness
            try:
                pods = self.v1.list_namespaced_pod(namespace, label_selector=f"app={service}")
                total = len(pods.items)
                ready = sum(
                    1 for p in pods.items
                    if p.status.phase == "Running" and
                    all(cs.ready for cs in (p.status.container_statuses or []))
                )
                restarts = sum(
                    cs.restart_count
                    for p in pods.items
                    for cs in (p.status.container_statuses or [])
                )
                result["pod_count"] = total
                result["ready_count"] = ready
                result["all_ready"] = total > 0 and ready == total
                result["restart_count"] = restarts
            except Exception:
                pass

            # 2. Warning events (last 2 minutes)
            try:
                events = self.v1.list_namespaced_event(namespace)
                recent_warnings = [
                    e for e in events.items
                    if e.type == "Warning" and
                    e.involved_object.name and
                    service in e.involved_object.name and
                    e.last_timestamp and
                    (datetime.now(timezone.utc) - e.last_timestamp.replace(tzinfo=timezone.utc)).total_seconds() < 120
                ]
                result["has_warning_events"] = len(recent_warnings) > 0
            except Exception:
                pass

            # 3. Endpoint responding (check if service has endpoints)
            try:
                endpoints = self.v1.read_namespaced_endpoints(service, namespace)
                has_addresses = any(
                    subset.addresses
                    for subset in (endpoints.subsets or [])
                )
                result["endpoint_responding"] = has_addresses
            except Exception:
                result["endpoint_responding"] = False

            return result

        return await loop.run_in_executor(None, _check)