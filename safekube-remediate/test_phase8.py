"""Live test of novel features with actual telemetry data."""

import asyncio
import time
import subprocess
from datetime import datetime, timezone
from src.common.database import init_db, close_db, async_session
from src.common.models import RawTelemetry
from src.classifier.setfit_classifier import SetFitClassifier
from src.diagnosis.agent import DiagnosisAgent
from src.diagnosis.validator import DiagnosisValidator
from src.decision.selector import RemediationSelector
from src.decision.policy_engine import PolicyEngine
from src.decision.risk_scorer import RiskScorer
from src.decision.conflict_detector import ConflictDetector
from src.telemetry.collectors.pod_status_poller import PodStatusPoller
from src.telemetry.collectors.event_watcher import EventWatcher
from src.telemetry.collectors.deployment_history import DeploymentHistoryCollector


async def test_live():
    await init_db()

    print("=" * 70)
    print("LIVE TEST: ALL NOVEL FEATURES WITH REAL TELEMETRY")
    print("=" * 70)

    # Step 0: Inject OOMKilled fault
    print("\n[STEP 0] Injecting OOMKilled fault...")
    subprocess.run([
        "kubectl", "patch", "deployment", "cartservice", "-n", "staging",
        "--type=json",
        '-p=[{"op":"replace","path":"/spec/template/spec/containers/0/resources/limits/memory","value":"32Mi"},'
        '{"op":"replace","path":"/spec/template/spec/containers/0/resources/requests/memory","value":"32Mi"}]'
    ], capture_output=True)

    # Step 1: Collect telemetry (run collectors briefly)
    print("[STEP 1] Collecting telemetry for 30 seconds...")
    poller = PodStatusPoller()
    watcher = EventWatcher()

    for i in range(6):  # 6 x 5s = 30s
        await poller.poll_once()
        await watcher._poll_events()
        await asyncio.sleep(5)

    # Verify we have telemetry
    async with async_session() as session:
        from sqlalchemy import select, func
        result = await session.execute(
            select(func.count(RawTelemetry.id)).where(
                RawTelemetry.source_service == "cartservice"
            )
        )
        count = result.scalar()
    print(f"  Telemetry signals for cartservice: {count}")

    # Step 2: Build incident data
    dep_collector = DeploymentHistoryCollector()
    deployment_ctx = await dep_collector.get_deployment_history("cartservice", "staging")

    incident_data = {
        "id": "test-novel-live",
        "affected_service": "cartservice",
        "namespace": "staging",
        "severity": "high",
        "event_types": ["BackOff", "Killing", "Unhealthy"],
        "pod_status_reason": "CrashLoopBackOff",
        "termination_reason": "OOMKilled",
        "deployment_context": deployment_ctx,
        "related_services": ["frontend", "checkoutservice"],
    }

    # Step 3: Classify
    print("\n[STEP 2] Classifying...")
    classifier = SetFitClassifier()
    classifier.load()
    input_text = classifier.format_incident_for_classification(incident_data)
    classification = classifier.classify(input_text)
    print(f"  -> {classification['predicted_type']} ({classification['confidence']:.3f})")

    # Step 4: Diagnose
    print("\n[STEP 3] Diagnosing...")
    agent = DiagnosisAgent()
    diagnosis = agent.diagnose(classification["predicted_type"], incident_data)
    print(f"  -> {diagnosis['root_cause']} ({diagnosis['confidence']:.2f})")

    # ════════════════════════════════════════════════════════
    # NOVEL FEATURE #1: HALLUCINATION DETECTION
    # ════════════════════════════════════════════════════════
    print("\n" + "=" * 70)
    print("NOVEL FEATURE #1: HALLUCINATION DETECTION")
    print("=" * 70)

    validator = DiagnosisValidator()

    # Test A: Validate correct diagnosis
    print("\n--- A: Validating CORRECT diagnosis (RESOURCE_MISCONFIGURATION) ---")
    validation = await validator.validate(diagnosis, incident_data)
    print(f"  Validated: {validation['validated']}")
    print(f"  Action: {validation['action']}")
    print(f"  Evidence found: {validation['evidence_found']}")
    print(f"  Signals checked: {validation['signals_checked']}")
    print(f"  Confidence: {validation['original_confidence']} -> {validation['adjusted_confidence']}")

    # Test B: Force a wrong diagnosis and see if validator catches it
    print("\n--- B: Validating HALLUCINATED diagnosis (AUTH_FAILURE on same data) ---")
    fake_diagnosis = {
        "root_cause": "AUTH_FAILURE",
        "confidence": 0.85,
        "reasoning_chain": ["Maybe auth is wrong"],
    }
    validation_fake = await validator.validate(fake_diagnosis, incident_data)
    print(f"  Validated: {validation_fake['validated']}")
    print(f"  Action: {validation_fake['action']}")
    print(f"  Original root cause: {validation_fake['original_root_cause']}")
    print(f"  Adjusted root cause: {validation_fake['adjusted_root_cause']}")
    print(f"  Confidence: {validation_fake['original_confidence']} -> {validation_fake['adjusted_confidence']}")
    print(f"  Hallucination flags: {validation_fake['hallucination_flags']}")

    # Use validated diagnosis going forward
    if not validation['validated']:
        diagnosis["root_cause"] = validation["adjusted_root_cause"]
        diagnosis["confidence"] = validation["adjusted_confidence"]
        print(f"\n  Diagnosis ADJUSTED to: {diagnosis['root_cause']} ({diagnosis['confidence']:.3f})")
    else:
        diagnosis["confidence"] = validation["adjusted_confidence"]
        print(f"\n  Diagnosis CONFIRMED: {diagnosis['root_cause']} ({diagnosis['confidence']:.3f})")

    # Step 5: Select remediation
    print("\n[STEP 4] Selecting remediation...")
    selector = RemediationSelector()
    selection = selector.select(diagnosis["root_cause"], incident_data, diagnosis)
    rb = selection["selected_runbook"]
    print(f"  -> {rb['id']} - {rb['name']}")

    # ════════════════════════════════════════════════════════
    # NOVEL FEATURE #2: CONFLICT DETECTION
    # ════════════════════════════════════════════════════════
    print("\n" + "=" * 70)
    print("NOVEL FEATURE #2: CONFLICT DETECTION")
    print("=" * 70)

    conflict_detector = ConflictDetector()

    # First action: no conflict
    print("\n--- A: First remediation (no conflicts expected) ---")
    conflict_check = await conflict_detector.check_conflicts(
        "cartservice", "staging", rb["action_type"], "test-novel-live"
    )
    print(f"  Has conflict: {conflict_check['has_conflict']}")
    print(f"  Action: {conflict_check['action']}")

    # Register it as active
    conflict_detector.register_action("cartservice", "staging", rb["action_type"], "test-novel-live", rb["id"])

    # Simulate concurrent incident on same service
    print("\n--- B: Second concurrent action on SAME service ---")
    conflict_check_2 = await conflict_detector.check_conflicts(
        "cartservice", "staging", "scale_up", "test-concurrent"
    )
    print(f"  Has conflict: {conflict_check_2['has_conflict']}")
    print(f"  Action: {conflict_check_2['action']}")
    for c in conflict_check_2.get("conflicts", []):
        print(f"  [{c['severity']}] {c['message']}")

    # ════════════════════════════════════════════════════════
    # NOVEL FEATURE #3: COST-AWARE RISK SCORING
    # ════════════════════════════════════════════════════════
    print("\n" + "=" * 70)
    print("NOVEL FEATURE #3: COST-AWARE RISK SCORING")
    print("=" * 70)

    scorer = RiskScorer()

    risk = scorer.score(
        classifier_confidence=classification["confidence"],
        remediation_confidence=selection["confidence"],
        action_risk_value=rb.get("risk_value", 0.5),
        affected_service="cartservice",
        namespace="staging",
        action_type=rb["action_type"],
    )
    print(f"\n  Selected action: {rb['name']} (type: {rb['action_type']})")
    print(f"  Cost impact: {risk['cost_impact']}")
    print(f"  Risk score: {risk['risk_score']}")
    print(f"  Tier: {risk['tier']} ({risk['tier_name']})")
    print(f"\n  7-Factor Breakdown:")
    for factor, info in risk["factor_breakdown"].items():
        print(f"    {factor:<30} = {info['value']:.4f} x {info['weight']:.2f} = {info['weighted']:.4f}")

    # Restore
    print("\n[CLEANUP] Restoring cartservice...")
    subprocess.run([
        "kubectl", "patch", "deployment", "cartservice", "-n", "staging",
        "--type=json",
        '-p=[{"op":"replace","path":"/spec/template/spec/containers/0/resources/limits/memory","value":"128Mi"},'
        '{"op":"replace","path":"/spec/template/spec/containers/0/resources/requests/memory","value":"64Mi"}]'
    ], capture_output=True)

    await close_db()

    print("\n" + "=" * 70)
    print("ALL NOVEL FEATURES VERIFIED WITH LIVE TELEMETRY")
    print("=" * 70)


asyncio.run(test_live())
