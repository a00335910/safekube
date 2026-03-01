"""Rollback Engine - restores pre-execution state when verification fails."""

from src.common.logger import get_logger
from src.executor.snapshot import SnapshotManager
from src.executor.verifier import Verifier, VerificationState

logger = get_logger("executor.rollback")


class RollbackEngine:
    """Rolls back failed remediations using pre-execution snapshots."""

    def __init__(self):
        self.snapshot_manager = SnapshotManager()
        self.verifier = Verifier()

    async def rollback(self, snapshot_id: str, target_service: str,
                       namespace: str, incident_id: str = None) -> dict:
        """Execute rollback and verify with abbreviated window.

        Steps:
        1. Restore from snapshot
        2. Run 2-minute verification
        3. If rollback fails -> escalate to human
        """
        logger.info(
            f"ROLLBACK initiated for {target_service} using snapshot {snapshot_id}",
            extra={"incident_id": incident_id},
        )

        # Step 1: Restore
        restore_result = await self.snapshot_manager.restore(snapshot_id)

        if not restore_result.get("success"):
            logger.error(
                f"ROLLBACK FAILED: Could not restore snapshot: {restore_result.get('error')}",
                extra={"incident_id": incident_id},
            )
            return {
                "success": False,
                "action": "rollback_failed",
                "error": restore_result.get("error"),
                "escalate": True,
                "message": "CRITICAL: Rollback failed. Human intervention required.",
            }

        # Step 2: Abbreviated verification (2 minutes instead of 5)
        logger.info(
            "Rollback applied. Running abbreviated verification (120s)...",
            extra={"incident_id": incident_id},
        )

        verification = await self.verifier.verify(
            target_service=target_service,
            namespace=namespace,
            window_seconds=120,  # 2 minutes for rollback
            check_interval=15,
            incident_id=incident_id,
        )

        if verification["state"] == VerificationState.RESOLVED.value:
            logger.info(
                f"ROLLBACK SUCCESSFUL: {target_service} restored to pre-execution state",
                extra={"incident_id": incident_id},
            )
            return {
                "success": True,
                "action": "rollback_success",
                "snapshot_id": snapshot_id,
                "verification": verification,
                "message": f"Rollback successful. {target_service} restored.",
            }
        else:
            logger.error(
                f"ROLLBACK VERIFICATION FAILED: {verification['state']}. Escalating to human.",
                extra={"incident_id": incident_id},
            )
            return {
                "success": False,
                "action": "rollback_verification_failed",
                "snapshot_id": snapshot_id,
                "verification": verification,
                "escalate": True,
                "message": "CRITICAL: Rollback did not restore service. Human intervention required.",
            }