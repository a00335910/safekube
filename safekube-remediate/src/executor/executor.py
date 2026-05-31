"""Main Executor - orchestrates the 4-step execution protocol."""

import asyncio
from datetime import datetime, timezone
from src.common.logger import get_logger
from src.common.database import async_session
from src.executor.snapshot import SnapshotManager
from src.executor.verifier import Verifier, VerificationState
from src.executor.rollback import RollbackEngine
from src.executor.actions.restart import RestartAction
from src.executor.actions.rollback_deploy import RollbackDeployAction
from src.executor.actions.scale_up import ScaleUpAction
from src.executor.actions.increase_memory import IncreaseMemoryAction
from src.executor.actions.increase_cpu import IncreaseCPUAction
from src.executor.actions.fix_image import FixImageAction
from src.executor.actions.restart_coredns import RestartCoreDNSAction
from src.executor.actions.collect_diagnostics import CollectDiagnosticsAction

logger = get_logger("executor.main")

ACTION_MAP = {
    "restart": RestartAction,
    "rollback": RollbackDeployAction,
    "scale_up": ScaleUpAction,
    "increase_memory": IncreaseMemoryAction,
    "increase_cpu": IncreaseCPUAction,
    "fix_image": FixImageAction,
    "restart_coredns": RestartCoreDNSAction,
    "collect_diagnostics": CollectDiagnosticsAction,
}


class Executor:
    """Executes remediation actions with the 4-step safety protocol."""

    def __init__(self):
        self.snapshot_manager = SnapshotManager()
        self.verifier = Verifier()
        self.rollback_engine = RollbackEngine()

    async def execute(self, decision: dict, incident_data: dict) -> dict:
        """Full execution protocol.

        Steps:
        1. Pre-execution snapshot
        2. Dry-run validation (basic check)
        3. Execute the action
        4. Verify + rollback if needed
        """
        # action comes from the LLM agent output via the decision pipeline
        action = decision["selection"]["action"]
        action_type = action["type"]
        service = action.get("target_deployment", incident_data.get("affected_service", "unknown"))
        namespace = action.get("namespace", incident_data.get("namespace", "staging"))
        incident_id = incident_data.get("id", "unknown")

        logger.info(
            f"EXECUTING: {action_type} on {service}/{namespace} (incident={incident_id})",
            extra={"incident_id": incident_id},
        )

        execution_record = {
            "incident_id": incident_id,
            "action_type": action_type,
            "target_service": service,
            "namespace": namespace,
            "fault_type": decision["selection"].get("fault_type", "unknown"),
            "started_at": datetime.now(timezone.utc).isoformat(),
        }

        # Step 1: Snapshot
        try:
            snapshot_id = await self.snapshot_manager.capture(incident_id, service, namespace)
            execution_record["snapshot_id"] = snapshot_id
            logger.info(f"Snapshot captured: {snapshot_id}", extra={"incident_id": incident_id})
        except Exception as e:
            logger.error(f"Snapshot failed: {e}", extra={"incident_id": incident_id})
            execution_record["error"] = f"Snapshot failed: {e}"
            execution_record["outcome"] = "aborted"
            return execution_record

        # Step 2: Get the action handler
        action_class = ACTION_MAP.get(action_type)
        if not action_class:
            execution_record["error"] = f"Unknown action type: {action_type}"
            execution_record["outcome"] = "aborted"
            return execution_record

        action = action_class()

        # Step 3: Execute
        try:
            params = action.get("parameters", {})
            action_result = await action.execute(
                target_service=service,
                namespace=namespace,
                snapshot=None,
                **params,
            )
            execution_record["action_result"] = action_result

            if not action_result.get("success"):
                execution_record["outcome"] = "action_failed"
                execution_record["error"] = action_result.get("error")
                logger.error(
                    f"Action failed: {action_result.get('error')}",
                    extra={"incident_id": incident_id},
                )
                return execution_record

            logger.info(
                f"Action executed: {action_result.get('message')}",
                extra={"incident_id": incident_id},
            )

        except Exception as e:
            execution_record["error"] = f"Execution error: {e}"
            execution_record["outcome"] = "execution_error"
            logger.error(f"Execution error: {e}", extra={"incident_id": incident_id})
            # Rollback on execution error
            rollback_result = await self.rollback_engine.rollback(
                snapshot_id, service, namespace, incident_id
            )
            execution_record["rollback"] = rollback_result
            return execution_record

        # Step 4: Verify
        if action_type == "collect_diagnostics":
            # No verification needed for diagnostic collection
            execution_record["outcome"] = "completed"
            execution_record["completed_at"] = datetime.now(timezone.utc).isoformat()
            return execution_record

        logger.info("Starting post-execution verification...", extra={"incident_id": incident_id})

        # Wait a moment for K8s to start rolling out changes
        await asyncio.sleep(10)

        verification = await self.verifier.verify(
            target_service=service,
            namespace=namespace,
            window_seconds=300,  # 5 minutes
            check_interval=15,
            incident_id=incident_id,
        )

        execution_record["verification"] = verification

        if verification["state"] == VerificationState.RESOLVED.value:
            execution_record["outcome"] = "resolved"
            execution_record["completed_at"] = datetime.now(timezone.utc).isoformat()
            logger.info(
                f"REMEDIATION SUCCESSFUL: {service} is healthy",
                extra={"incident_id": incident_id},
            )

        elif verification["state"] == VerificationState.REGRESSION.value:
            logger.warning(
                f"REGRESSION detected. Initiating rollback...",
                extra={"incident_id": incident_id},
            )
            rollback_result = await self.rollback_engine.rollback(
                snapshot_id, service, namespace, incident_id
            )
            execution_record["rollback"] = rollback_result
            execution_record["outcome"] = "rolled_back"

        else:
            # UNKNOWN or TIMEOUT
            execution_record["outcome"] = "escalated"
            execution_record["escalate"] = True
            logger.warning(
                f"Verification inconclusive ({verification['state']}). Escalating to human.",
                extra={"incident_id": incident_id},
            )

        execution_record["completed_at"] = datetime.now(timezone.utc).isoformat()
        return execution_record