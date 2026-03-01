import asyncio
import json
from src.common.database import async_session
from src.common.models import Incident
from src.classifier.setfit_classifier import SetFitClassifier
from src.diagnosis.agent import DiagnosisAgent
from src.decision.selector import RemediationSelector
from src.decision.policy_engine import PolicyEngine
from src.decision.risk_scorer import RiskScorer
from sqlalchemy import select


async def test_phase4():
    # Load incident
    async with async_session() as session:
        result = await session.execute(select(Incident).limit(1))
        incident = result.scalar_one_or_none()

    if not incident:
        print("No incidents found.")
        return

    print("=" * 60)
    print("INCIDENT")
    print("=" * 60)
    print(f"  ID: {incident.id}")
    print(f"  Trigger: {incident.trigger_type}")
    print(f"  Service: {incident.affected_service}")
    print()

    # Classify
    print("=" * 60)
    print("CLASSIFICATION")
    print("=" * 60)
    classifier = SetFitClassifier()
    classifier.load()

    incident_data = {
        "id": incident.id,
        "affected_service": incident.affected_service,
        "namespace": incident.namespace,
        "severity": incident.severity,
        "event_types": incident.correlated_signals.get("event_types", []),
        "recent_log_lines": [],
        "pod_status_reason": incident.correlated_signals.get("pod_status_reason", "None"),
        "termination_reason": incident.correlated_signals.get("termination_reason", "None"),
        "deployment_context": incident.deployment_context,
        "related_services": incident.related_services or [],
    }

    input_text = classifier.format_incident_for_classification(incident_data)
    classification = classifier.classify(input_text)
    print(f"  Predicted: {classification['predicted_type']}")
    print(f"  Confidence: {classification['confidence']}")
    print()

    # Diagnose
    print("=" * 60)
    print("DIAGNOSIS")
    print("=" * 60)
    agent = DiagnosisAgent()
    diagnosis = agent.diagnose(classification["predicted_type"], incident_data)
    print(f"  Root cause: {diagnosis['root_cause']}")
    print(f"  Confidence: {diagnosis['confidence']}")
    for step in diagnosis.get("reasoning_chain", []):
        print(f"    -> {step}")
    print()

    # Select remediation
    print("=" * 60)
    print("REMEDIATION SELECTION")
    print("=" * 60)
    selector = RemediationSelector()
    selection = selector.select(diagnosis["root_cause"], incident_data, diagnosis)
    rb = selection["selected_runbook"]
    print(f"  Selected: {rb['id']} - {rb['name']}")
    print(f"  Risk level: {rb['risk_level']}")
    print(f"  Reasoning: {selection['reasoning']}")
    if selection["alternatives"]:
        print(f"  Alternatives: {[a['runbook']['id'] + ' ' + a['runbook']['name'] for a in selection['alternatives']]}")
    print()

    # Policy check
    print("=" * 60)
    print("POLICY VALIDATION")
    print("=" * 60)
    policy = PolicyEngine()
    policy_result = await policy.validate(selection, incident_data)
    print(f"  Allowed: {policy_result['allowed']}")
    print(f"  Reason: {policy_result['reason']}")
    print()

    # Risk scoring
    print("=" * 60)
    print("RISK SCORING")
    print("=" * 60)
    scorer = RiskScorer()
    risk = scorer.score(
        classifier_confidence=classification["confidence"],
        remediation_confidence=selection["confidence"],
        action_risk_value=rb.get("risk_value", 0.5),
        affected_service=incident.affected_service,
        namespace=incident.namespace,
    )
    print(f"  Risk Score: {risk['risk_score']}")
    print(f"  Tier: {risk['tier']} ({risk['tier_name']})")
    print("  Factor breakdown:")
    for factor, info in risk["factor_breakdown"].items():
        print(f"    {factor}: {info['value']} x {info['weight']} = {info['weighted']}")
    print()

    print("=" * 60)
    print("DECISION SUMMARY")
    print("=" * 60)
    print(f"  Action: {risk['tier_name']}")
    print(f"  Runbook: {rb['id']} - {rb['name']}")
    print(f"  Risk: {risk['risk_score']} (Tier {risk['tier']})")
    print(f"  Policy: {'ALLOWED' if policy_result['allowed'] else 'BLOCKED'}")


asyncio.run(test_phase4())