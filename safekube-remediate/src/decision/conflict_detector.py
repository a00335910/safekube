"""Conflict Detector - prevents conflicting concurrent remediations.

Checks the active execution queue before approving new actions.
Detects conflicts like:
- Same service being remediated by two different actions
- Contradictory actions (scale up + scale down)
- Resource contention (two services competing for same quota)
"""

from datetime import datetime, timezone, timedelta
from sqlalchemy import select, and_
from src.common.database import async_session
from src.common.logger import get_logger
from src.common.models import Incident

logger = get_logger("decision.conflict_detector")

# Conflicting action pairs - if one is active, the other is blocked
CONFLICT_MATRIX = {
    ("increase_memory", "scale_up"): "Both increase resource usage simultaneously",
    ("increase_cpu", "scale_up"): "Both increase resource usage simultaneously",
    ("rollback", "increase_memory"): "Rollback would undo memory increase",
    ("rollback", "increase_cpu"): "Rollback would undo CPU increase",
    ("rollback", "fix_image"): "Both modify the deployment image",
    ("restart", "rollback"): "Restart is pointless if rolling back",
    ("restart_coredns", "restart_coredns"): "Duplicate CoreDNS restart",
}


class ConflictDetector:
    """Detects conflicts between proposed and in-flight remediations."""

    def __init__(self):
        # In-memory active actions queue
        # Key: (service, namespace), Value: list of active action records
        self._active_actions: dict[tuple, list] = {}
        self._action_ttl_seconds = 600  # Actions expire after 10 min

    def register_action(self, service: str, namespace: str, action_type: str,
                        incident_id: str, runbook_id: str):
        """Register a new action as active."""
        key = (service, namespace)
        if key not in self._active_actions:
            self._active_actions[key] = []

        self._active_actions[key].append({
            "action_type": action_type,
            "incident_id": incident_id,
            "runbook_id": runbook_id,
            "started_at": datetime.now(timezone.utc),
        })

        logger.info(
            f"Action registered: {action_type} on {service}/{namespace} ({incident_id})",
            extra={"incident_id": incident_id},
        )

    def complete_action(self, service: str, namespace: str, incident_id: str):
        """Mark an action as completed."""
        key = (service, namespace)
        if key in self._active_actions:
            self._active_actions[key] = [
                a for a in self._active_actions[key]
                if a["incident_id"] != incident_id
            ]
            if not self._active_actions[key]:
                del self._active_actions[key]

    def _cleanup_expired(self):
        """Remove expired actions from the queue."""
        now = datetime.now(timezone.utc)
        cutoff = now - timedelta(seconds=self._action_ttl_seconds)

        for key in list(self._active_actions.keys()):
            self._active_actions[key] = [
                a for a in self._active_actions[key]
                if a["started_at"] > cutoff
            ]
            if not self._active_actions[key]:
                del self._active_actions[key]

    async def check_conflicts(
        self,
        proposed_service: str,
        proposed_namespace: str,
        proposed_action_type: str,
        proposed_incident_id: str,
    ) -> dict:
        """Check if a proposed action conflicts with active actions.

        Returns:
            dict with:
                - has_conflict: bool
                - conflicts: list of conflict descriptions
                - action: "proceed" | "wait" | "block"
                - wait_seconds: int (if action is "wait")
        """
        self._cleanup_expired()

        conflicts = []
        key = (proposed_service, proposed_namespace)

        # Check 1: Same service already being remediated
        if key in self._active_actions:
            for active in self._active_actions[key]:
                # Same service, different action
                conflicts.append({
                    "type": "same_service",
                    "message": f"Service {proposed_service} already has active action: "
                               f"{active['action_type']} (incident: {active['incident_id']})",
                    "active_action": active["action_type"],
                    "active_incident": active["incident_id"],
                    "severity": "high",
                })

                # Check conflict matrix for contradictions
                pair1 = (proposed_action_type, active["action_type"])
                pair2 = (active["action_type"], proposed_action_type)

                if pair1 in CONFLICT_MATRIX:
                    conflicts.append({
                        "type": "contradictory_actions",
                        "message": f"Contradictory: {proposed_action_type} conflicts with "
                                   f"active {active['action_type']}: {CONFLICT_MATRIX[pair1]}",
                        "severity": "critical",
                    })
                elif pair2 in CONFLICT_MATRIX:
                    conflicts.append({
                        "type": "contradictory_actions",
                        "message": f"Contradictory: {proposed_action_type} conflicts with "
                                   f"active {active['action_type']}: {CONFLICT_MATRIX[pair2]}",
                        "severity": "critical",
                    })

        # Check 2: Cluster-wide action conflicts (e.g., CoreDNS restart)
        if proposed_action_type == "restart_coredns":
            for svc_key, actions in self._active_actions.items():
                if svc_key != key:
                    for active in actions:
                        conflicts.append({
                            "type": "cluster_wide_conflict",
                            "message": f"CoreDNS restart would affect {svc_key[0]} which has "
                                       f"active {active['action_type']}",
                            "severity": "high",
                        })

        # Check 3: Namespace resource contention
        namespace_actions = [
            (svc_key, a)
            for svc_key, actions in self._active_actions.items()
            for a in actions
            if svc_key[1] == proposed_namespace and svc_key[0] != proposed_service
        ]
        resource_intensive = ["scale_up", "increase_memory", "increase_cpu"]
        if proposed_action_type in resource_intensive:
            for svc_key, active in namespace_actions:
                if active["action_type"] in resource_intensive:
                    conflicts.append({
                        "type": "resource_contention",
                        "message": f"Both {proposed_service} ({proposed_action_type}) and "
                                   f"{svc_key[0]} ({active['action_type']}) increasing resources "
                                   f"in namespace {proposed_namespace}",
                        "severity": "medium",
                    })

        # Determine action
        if not conflicts:
            result = {
                "has_conflict": False,
                "conflicts": [],
                "action": "proceed",
            }
        else:
            critical = any(c["severity"] == "critical" for c in conflicts)
            high = any(c["severity"] == "high" for c in conflicts)

            if critical:
                result = {
                    "has_conflict": True,
                    "conflicts": conflicts,
                    "action": "block",
                    "reason": "Contradictory actions detected",
                }
            elif high:
                result = {
                    "has_conflict": True,
                    "conflicts": conflicts,
                    "action": "wait",
                    "wait_seconds": 120,
                    "reason": "Service has active remediation, wait for completion",
                }
            else:
                result = {
                    "has_conflict": True,
                    "conflicts": conflicts,
                    "action": "proceed",
                    "note": "Minor conflicts detected, proceeding with caution",
                }

            for c in conflicts:
                logger.warning(
                    f"CONFLICT [{c['severity']}]: {c['message']}",
                    extra={"incident_id": proposed_incident_id},
                )

        return result

    def get_active_actions(self) -> dict:
        """Get all currently active actions (for monitoring)."""
        self._cleanup_expired()
        return {
            f"{k[0]}/{k[1]}": [
                {
                    "action_type": a["action_type"],
                    "incident_id": a["incident_id"],
                    "started_at": a["started_at"].isoformat(),
                    "age_seconds": (datetime.now(timezone.utc) - a["started_at"]).total_seconds(),
                }
                for a in v
            ]
            for k, v in self._active_actions.items()
        }