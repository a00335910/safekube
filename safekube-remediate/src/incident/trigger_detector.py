"""Detects incident-triggering conditions from telemetry signals."""

from datetime import datetime, timezone
from src.common.logger import get_logger
from src.common.models import RawTelemetry

logger = get_logger("incident.trigger_detector")

# Trigger conditions mapped to incident types
TRIGGER_CONDITIONS = {
    "oomkilled": {
        "telemetry_type": "pod_status",
        "match": lambda payload: any(
            c.get("last_termination_reason") == "OOMKilled" or
            (c.get("state") == "terminated" and c.get("reason") == "OOMKilled")
            for c in payload.get("containers", [])
        ),
        "severity": "high",
    },
    "crashloop_backoff": {
        "telemetry_type": "pod_status",
        "match": lambda payload: any(
            c.get("reason") == "CrashLoopBackOff"
            for c in payload.get("containers", [])
        ),
        "severity": "high",
    },
    "image_pull_backoff": {
        "telemetry_type": "pod_status",
        "match": lambda payload: any(
            c.get("reason") in ("ImagePullBackOff", "ErrImagePull")
            for c in payload.get("containers", [])
        ),
        "severity": "medium",
    },
    "readiness_probe_fail": {
        "telemetry_type": "k8s_event",
        "match": lambda payload: (
            payload.get("reason") == "Unhealthy" and
            "Readiness probe failed" in (payload.get("message") or "")
        ),
        "severity": "medium",
    },
    "liveness_probe_fail": {
        "telemetry_type": "k8s_event",
        "match": lambda payload: (
            payload.get("reason") == "Unhealthy" and
            "Liveness probe failed" in (payload.get("message") or "")
        ),
        "severity": "high",
    },
    "dns_failure": {
        "telemetry_type": "container_log",
        "match": lambda payload: any(
            "dns" in line.lower() and ("failure" in line.lower() or "error" in line.lower())
            for line in payload.get("error_lines", [])
        ),
        "severity": "critical",
    },
}


class TriggerDetector:
    """Scans telemetry signals for incident trigger conditions."""

    def __init__(self):
        # Track recently fired triggers to avoid duplicates
        # Key: "trigger_type:service_name", Value: timestamp
        self._recent_triggers: dict[str, datetime] = {}
        self._cooldown_seconds = 120  # Don't re-trigger same type+service within 2 min

    def check_signal(self, telemetry: RawTelemetry) -> dict | None:
        """Check if a telemetry signal matches any trigger condition.

        Returns trigger info dict or None.
        """
        for trigger_type, condition in TRIGGER_CONDITIONS.items():
            # Match telemetry type
            if telemetry.telemetry_type != condition["telemetry_type"]:
                continue

            # Match payload condition
            if not condition["match"](telemetry.payload):
                continue

            # Cooldown check
            trigger_key = f"{trigger_type}:{telemetry.source_service}"
            now = datetime.now(timezone.utc)
            last_fired = self._recent_triggers.get(trigger_key)

            if last_fired and (now - last_fired).total_seconds() < self._cooldown_seconds:
                continue  # Still in cooldown

            # Fire trigger!
            self._recent_triggers[trigger_key] = now
            logger.info(
                f"TRIGGER FIRED: {trigger_type} on {telemetry.source_service}",
                extra={"incident_id": None},
            )

            return {
                "trigger_type": trigger_type,
                "severity": condition["severity"],
                "source_service": telemetry.source_service,
                "source_pod": telemetry.source_pod,
                "namespace": telemetry.namespace,
                "trigger_signal": {
                    "telemetry_id": telemetry.id,
                    "telemetry_type": telemetry.telemetry_type,
                    "raw_text": telemetry.raw_text,
                    "payload": telemetry.payload,
                    "timestamp": telemetry.timestamp.isoformat() if telemetry.timestamp else None,
                },
                "detected_at": now.isoformat(),
            }

        return None