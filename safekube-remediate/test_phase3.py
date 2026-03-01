import asyncio
import json
from src.common.database import async_session
from src.common.models import Incident
from src.classifier.setfit_classifier import SetFitClassifier
from src.diagnosis.agent import DiagnosisAgent
from sqlalchemy import select


async def test_phase3():
    # Step 1: Load the incident from Phase 2
    async with async_session() as session:
        result = await session.execute(select(Incident).limit(1))
        incident = result.scalar_one_or_none()

    if not incident:
        print("No incidents found. Run Phase 2 first.")
        return

    print("=== INCIDENT ===")
    print(f"ID: {incident.id}")
    print(f"Trigger: {incident.trigger_type}")
    print(f"Service: {incident.affected_service}")
    print(f"Title: {incident.title}")
    print()

    # Step 2: Classify
    print("=== CLASSIFICATION ===")
    classifier = SetFitClassifier()
    classifier.load()

    incident_data = {
        "event_types": incident.correlated_signals.get("event_types", []),
        "recent_log_lines": [],
        "pod_status_reason": incident.correlated_signals.get("pod_status_reason", "None"),
        "termination_reason": incident.correlated_signals.get("termination_reason", "None"),
    }

    input_text = classifier.format_incident_for_classification(incident_data)
    print(f"Input text: {input_text[:200]}...")

    classification = classifier.classify(input_text)
    print(f"Predicted type: {classification['predicted_type']}")
    print(f"Confidence: {classification['confidence']}")
    print(f"Top 3: {classification['top_3']}")
    print(f"Needs review: {classification['needs_review']}")
    print()

    # Step 3: Diagnose
    print("=== DIAGNOSIS ===")
    agent = DiagnosisAgent()

    bundle = {
        "id": incident.id,
        "affected_service": incident.affected_service,
        "namespace": incident.namespace,
        "severity": incident.severity,
        "pod_status_reason": incident.correlated_signals.get("pod_status_reason"),
        "termination_reason": incident.correlated_signals.get("termination_reason"),
        "event_types": incident.correlated_signals.get("event_types", []),
        "recent_log_lines": [],
        "deployment_context": incident.deployment_context,
        "related_services": incident.related_services or [],
    }

    diagnosis = agent.diagnose(classification["predicted_type"], bundle)
    print(f"Root cause: {diagnosis['root_cause']}")
    print(f"Confidence: {diagnosis['confidence']}")
    print("Reasoning chain:")
    for step in diagnosis.get("reasoning_chain", []):
        print(f"  - {step}")
    print("Contributing factors:")
    for factor in diagnosis.get("contributing_factors", []):
        print(f"  - {factor}")


asyncio.run(test_phase3())