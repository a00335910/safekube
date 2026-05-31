"""Generates structured 5-phase explanations for every incident."""

import uuid
from datetime import datetime, timezone
from sqlalchemy import String, DateTime, JSON
from sqlalchemy.orm import Mapped, mapped_column
from src.common.database import Base, async_session
from src.common.logger import get_logger

logger = get_logger("explainability.generator")


class Explanation(Base):
    """Stores the complete 5-phase explanation for each incident."""
    __tablename__ = "explanations"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    incident_id: Mapped[str] = mapped_column(String(36), nullable=False, unique=True, index=True)
    phases: Mapped[dict] = mapped_column(JSON, nullable=False)
    summary: Mapped[str] = mapped_column(String(1000), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))


class ExplainabilityGenerator:
    """Builds complete audit trail explanations."""

    async def generate(
        self,
        incident_id: str,
        incident_data: dict,
        classification: dict,
        diagnosis: dict,
        decision: dict,
        execution_result: dict,
    ) -> dict:
        """Generate the 5-phase explanation and persist it."""

        risk = decision.get("risk", {})
        selection = decision.get("selection", {})
        action = selection.get("action", {})
        verification = execution_result.get("verification", {})

        phases = {
            "detection": {
                "phase": 1,
                "title": "Detection",
                "trigger_type": incident_data.get("trigger_type", incident_data.get("pod_status_reason", "unknown")),
                "affected_service": incident_data.get("affected_service"),
                "namespace": incident_data.get("namespace"),
                "severity": incident_data.get("severity"),
                "event_types": incident_data.get("event_types", []),
                "pod_status_reason": incident_data.get("pod_status_reason"),
                "termination_reason": incident_data.get("termination_reason"),
                "detected_at": incident_data.get("detected_at", datetime.now(timezone.utc).isoformat()),
            },
            "classification": {
                "phase": 2,
                "title": "Classification",
                "fault_type": classification.get("fault_type"),
                "confidence": classification.get("fault_confidence"),
                "model": "gpt-4o-mini (unified)",
            },
            "diagnosis": {
                "phase": 3,
                "title": "Diagnosis",
                "root_cause": diagnosis.get("root_cause"),
                "severity": diagnosis.get("severity"),
                "reasoning": diagnosis.get("reasoning"),
                "model": "gpt-4o-mini",
            },
            "decision": {
                "phase": 4,
                "title": "Decision",
                "action_type": action.get("type"),
                "target_deployment": action.get("target_deployment"),
                "action_parameters": action.get("parameters", {}),
                "selection_reasoning": selection.get("reasoning"),
                "fault_type": selection.get("fault_type"),
                "policy_allowed": decision.get("policy_result", {}).get("allowed"),
                "policy_reason": decision.get("policy_result", {}).get("reason"),
                "risk_score": risk.get("risk_score"),
                "risk_tier": risk.get("tier"),
                "risk_tier_name": risk.get("tier_name"),
                "factor_breakdown": risk.get("factor_breakdown"),
            },
            "outcome": {
                "phase": 5,
                "title": "Outcome",
                "outcome": execution_result.get("outcome"),
                "action_result": execution_result.get("action_result", {}).get("message"),
                "verification_state": verification.get("state"),
                "verification_passed": verification.get("passed_checks"),
                "verification_total": verification.get("total_checks"),
                "rollback_triggered": execution_result.get("rollback") is not None,
                "started_at": execution_result.get("started_at"),
                "completed_at": execution_result.get("completed_at"),
                "total_duration_seconds": None,
            },
        }

        # Compute total duration
        if execution_result.get("started_at") and execution_result.get("completed_at"):
            start = datetime.fromisoformat(execution_result["started_at"])
            end = datetime.fromisoformat(execution_result["completed_at"])
            phases["outcome"]["total_duration_seconds"] = round((end - start).total_seconds(), 1)

        # Generate summary
        summary = (
            f"{phases['detection']['trigger_type'].upper()} on {phases['detection']['affected_service']} -> "
            f"Classified as {phases['classification']['fault_type']} ({phases['classification']['confidence']}) -> "
            f"Root cause: {phases['diagnosis']['root_cause']} -> "
            f"Applied {phases['decision']['action_type']} -> "
            f"Outcome: {phases['outcome']['outcome'].upper()}"
        )

        # Persist
        explanation = Explanation(
            incident_id=incident_id,
            phases=phases,
            summary=summary,
        )

        async with async_session() as session:
            session.add(explanation)
            await session.commit()

        logger.info(f"Explanation generated: {summary}", extra={"incident_id": incident_id})

        return {"incident_id": incident_id, "phases": phases, "summary": summary}