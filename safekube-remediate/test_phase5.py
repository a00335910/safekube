import asyncio
import subprocess
import time
from src.common.database import async_session, init_db, close_db
from src.common.models import Incident
from src.classifier.setfit_classifier import SetFitClassifier
from src.diagnosis.agent import DiagnosisAgent
from src.decision.selector import RemediationSelector
from src.decision.policy_engine import PolicyEngine
from src.decision.risk_scorer import RiskScorer
from src.executor.executor import Executor
from sqlalchemy import select


async def full_pipeline():
    await init_db()

    print("=" * 60)
    print("SAFEKUBE-REMEDIATE: FULL AUTONOMOUS PIPELINE")
    print("=" * 60)

    # Step 0: Inject fault
    print("\n[STEP 0] Injecting OOMKilled fault on cartservice...")
    subprocess.run([
        "kubectl", "patch", "deployment", "cartservice", "-n", "staging",
        "--type=json",
        "-p=[{\"op\": \"replace\", \"path\": \"/spec/template/spec/containers/0/resources/limits/memory\", \"value\": \"32Mi\"}, "
        "{\"op\": \"replace\", \"path\": \"/spec/template/spec/containers/0/resources/requests/memory\", \"value\": \"32Mi\"}]"
    ], capture_output=True)
    print("Fault injected. Waiting 15s for telemetry collection...")
    time.sleep(15)

    # We'll simulate the telemetry -> incident flow by creating the incident data directly
    # In production, the Telemetry Collector + Incident Builder do this automatically
    from src.telemetry.collectors.deployment_history import DeploymentHistoryCollector
    dep_collector = DeploymentHistoryCollector()
    deployment_ctx = await dep_collector.get_deployment_history("cartservice", "staging")

    incident_data = {
        "id": "test-phase5-pipeline",
        "affected_service": "cartservice",
        "namespace": "staging",
        "severity": "high",
        "event_types": ["BackOff", "Killing", "Unhealthy", "OOMKilling"],
        "recent_log_lines": [],
        "pod_status_reason": "CrashLoopBackOff",
        "termination_reason": "OOMKilled",
        "deployment_context": deployment_ctx,
        "related_services": ["frontend", "checkoutservice"],
    }

    # Step 1: Classify
    print("\n[STEP 1] Classifying incident...")
    classifier = SetFitClassifier()
    classifier.load()
    input_text = classifier.format_incident_for_classification(incident_data)
    classification = classifier.classify(input_text)
    print(f"  -> {classification['predicted_type']} (confidence: {classification['confidence']})")

    # Step 2: Diagnose
    print("\n[STEP 2] Diagnosing root cause...")
    agent = DiagnosisAgent()
    diagnosis = agent.diagnose(classification["predicted_type"], incident_data)
    print(f"  -> {diagnosis['root_cause']} (confidence: {diagnosis['confidence']})")
    for step in diagnosis.get("reasoning_chain", []):
        print(f"     {step}")

    # Step 3: Select remediation
    print("\n[STEP 3] Selecting remediation...")
    selector = RemediationSelector()
    selection = selector.select(diagnosis["root_cause"], incident_data, diagnosis)
    rb = selection["selected_runbook"]
    print(f"  -> {rb['id']} - {rb['name']}")

    # Step 4: Policy check
    print("\n[STEP 4] Validating policy...")
    policy = PolicyEngine()
    policy_result = await policy.validate(selection, incident_data)
    print(f"  -> Allowed: {policy_result['allowed']}")

    if not policy_result["allowed"]:
        print(f"  BLOCKED: {policy_result['reason']}")
        await close_db()
        return

    # Step 5: Risk scoring
    print("\n[STEP 5] Computing risk score...")
    scorer = RiskScorer()
    risk = scorer.score(
        classifier_confidence=classification["confidence"],
        remediation_confidence=selection["confidence"],
        action_risk_value=rb.get("risk_value", 0.5),
        affected_service="cartservice",
        namespace="staging",
    )
    print(f"  -> Score: {risk['risk_score']} | Tier {risk['tier']} ({risk['tier_name']})")

    # Step 6: Execute!
    print("\n[STEP 6] EXECUTING REMEDIATION...")
    print(f"  Action: {rb['name']} on cartservice")
    print("  This will take ~5 minutes (snapshot + execute + 5min verification)...")
    print()

    executor = Executor()
    decision = {"selection": selection}
    result = await executor.execute(decision, incident_data)

    # Results
    print("\n" + "=" * 60)
    print("RESULT")
    print("=" * 60)
    print(f"  Outcome: {result.get('outcome', 'unknown')}")
    print(f"  Runbook: {result.get('runbook_name')}")
    print(f"  Action result: {result.get('action_result', {}).get('message', 'N/A')}")

    if result.get("verification"):
        v = result["verification"]
        print(f"  Verification: {v['state']} ({v['passed_checks']}/{v['total_checks']} checks passed)")

    if result.get("rollback"):
        print(f"  Rollback: {result['rollback'].get('action')}")

    print(f"  Started: {result.get('started_at')}")
    print(f"  Completed: {result.get('completed_at')}")

    await close_db()


asyncio.run(full_pipeline())