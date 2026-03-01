import asyncio
from datetime import datetime, timezone
from src.common.database import init_db, close_db
from src.learning.store import LearningStore, LearningRecord
from src.learning.drift_detector import DriftDetector
from src.learning.feedback import FeedbackEngine
from src.explainability.generator import ExplainabilityGenerator, Explanation


async def test_phase6():
    await init_db()

    print("=" * 60)
    print("PHASE 6: LEARNING & EXPLAINABILITY")
    print("=" * 60)

    # ── Test Learning Store ──
    print("\n--- LEARNING STORE ---")
    store = LearningStore()

    # Record the successful Phase 5 result
    await store.record(
        incident_id="test-phase5-pipeline",
        incident_type="OOMKILLED",
        root_cause="RESOURCE_MISCONFIGURATION",
        runbook_id="RB-004",
        runbook_name="Increase Memory Limit",
        affected_service="cartservice",
        namespace="staging",
        classifier_confidence=0.6043,
        diagnosis_confidence=0.9,
        risk_score=0.2644,
        risk_tier=1,
        outcome="resolved",
        resolution_time_seconds=304.0,
        verification_passed=18,
        verification_total=20,
    )

    # Record the failed Phase 5 first attempt (scale up didn't work)
    await store.record(
        incident_id="test-phase5-attempt1",
        incident_type="OOMKILLED",
        root_cause="RESOURCE_MISCONFIGURATION",
        runbook_id="RB-003",
        runbook_name="Scale Up Replicas",
        affected_service="cartservice",
        namespace="staging",
        classifier_confidence=0.6043,
        diagnosis_confidence=0.3,
        risk_score=0.2819,
        risk_tier=1,
        outcome="rolled_back",
        resolution_time_seconds=102.0,
        verification_passed=0,
        verification_total=4,
        rollback_triggered=True,
    )

    # Add a few more synthetic records for richer stats
    for i, (outcome, rb, rt) in enumerate([
        ("resolved", "RB-004", 285.0),
        ("resolved", "RB-001", 180.0),
        ("resolved", "RB-004", 310.0),
        ("escalated", "RB-007", None),
    ]):
        await store.record(
            incident_id=f"synthetic-{i}",
            incident_type=["OOMKILLED", "CRASHLOOP_BACKOFF", "OOMKILLED", "DNS_FAILURE"][i],
            root_cause=["RESOURCE_MISCONFIGURATION", "CONFIG_ERROR", "RESOURCE_MISCONFIGURATION", "DNS_FAILURE"][i],
            runbook_id=rb,
            runbook_name=["Increase Memory", "Restart Pod", "Increase Memory", "Restart CoreDNS"][i],
            affected_service=["cartservice", "frontend", "productcatalogservice", "coredns"][i],
            namespace="staging",
            classifier_confidence=[0.85, 0.92, 0.78, 0.65][i],
            diagnosis_confidence=[0.9, 0.85, 0.88, 0.7][i],
            risk_score=[0.25, 0.2, 0.28, 0.6][i],
            risk_tier=[1, 1, 1, 2][i],
            outcome=outcome,
            resolution_time_seconds=rt,
            verification_passed=[19, 20, 17, 0][i],
            verification_total=20,
        )

    # Query stats
    print("\nOverall Stats:")
    stats = await store.get_overall_stats()
    print(f"  Success rate: {stats['overall']['success_rate']:.1%}")
    print(f"  Total: {stats['overall']['total']}")
    print(f"  Resolved: {stats['overall']['resolved']}")
    print(f"  Rolled back: {stats['overall']['rolled_back']}")
    print(f"  Escalated: {stats['overall']['escalated']}")

    print("\nMTTR Stats:")
    mttr = stats["mttr"]
    print(f"  Mean: {mttr['mean']}s")
    print(f"  Median: {mttr['median']}s")
    print(f"  Min: {mttr['min']}s")
    print(f"  Max: {mttr['max']}s")

    print("\nPer Incident Type:")
    for itype, data in stats["per_incident_type"].items():
        print(f"  {itype}: {data['success_rate']:.1%} ({data['resolved']}/{data['total']})")

    # ── Test Historical Success (feeds into Risk Scorer) ──
    print("\n--- FEEDBACK: RISK SCORER ---")
    feedback = FeedbackEngine()
    hsuccess = await feedback.get_risk_adjustment("OOMKILLED", "RB-004")
    print(f"  Hsuccess for OOMKILLED + RB-004: {hsuccess:.4f}")

    hsuccess_bad = await feedback.get_risk_adjustment("OOMKILLED", "RB-003")
    print(f"  Hsuccess for OOMKILLED + RB-003: {hsuccess_bad:.4f}")

    # ── Test Drift Detection ──
    print("\n--- DRIFT DETECTION ---")
    drift = DriftDetector()
    drift_result = await drift.check_drift()
    print(f"  Drift detected: {drift_result['drift_detected']}")
    print(f"  Records analyzed: {drift_result.get('records_analyzed', drift_result.get('records', 'N/A'))}")
    if drift_result.get("alerts"):
        for alert in drift_result["alerts"]:
            print(f"  ALERT: {alert['message']}")

    # ── Test Explainability ──
    print("\n--- EXPLAINABILITY ---")
    explainer = ExplainabilityGenerator()

    explanation = await explainer.generate(
        incident_id="test-phase5-pipeline",
        incident_data={
            "affected_service": "cartservice",
            "namespace": "staging",
            "severity": "high",
            "trigger_type": "crashloop_backoff",
            "event_types": ["BackOff", "Killing", "Unhealthy", "OOMKilling"],
            "pod_status_reason": "CrashLoopBackOff",
            "termination_reason": "OOMKilled",
        },
        classification={
            "predicted_type": "OOMKILLED",
            "confidence": 0.6043,
            "top_3": [
                {"type": "OOMKILLED", "confidence": 0.6043},
                {"type": "CRASHLOOP_BACKOFF", "confidence": 0.1275},
                {"type": "NETWORK_POLICY_BLOCK", "confidence": 0.0838},
            ],
            "needs_review": True,
        },
        diagnosis={
            "root_cause": "RESOURCE_MISCONFIGURATION",
            "confidence": 0.9,
            "reasoning_chain": [
                "Pod terminated due to OOMKilled",
                "Memory limit 32Mi insufficient for cartservice",
                "CrashLoopBackOff caused by repeated OOM kills",
            ],
            "contributing_factors": ["Low memory limit of 32Mi", "Single replica"],
        },
        decision={
            "selection": {
                "selected_runbook": {"id": "RB-004", "name": "Increase Memory Limit"},
                "reasoning": "Memory limit too low, increasing is the direct fix",
                "confidence": 0.9,
                "alternatives": [
                    {"runbook": {"id": "RB-005", "name": "Increase CPU Limit"}},
                    {"runbook": {"id": "RB-003", "name": "Scale Up Replicas"}},
                ],
            },
            "policy_result": {"allowed": True, "reason": "All policy checks passed"},
            "risk": {
                "risk_score": 0.2644,
                "tier": 1,
                "tier_name": "AUTO_EXECUTE",
                "factor_breakdown": {},
            },
        },
        execution_result={
            "outcome": "resolved",
            "action_result": {"message": "Memory increased: limit 32Mi -> 64Mi"},
            "verification": {"state": "resolved", "passed_checks": 18, "total_checks": 20},
            "started_at": "2026-02-28T20:58:10.909839+00:00",
            "completed_at": "2026-02-28T21:03:24.634892+00:00",
        },
    )

    print(f"\nExplanation Summary:")
    print(f"  {explanation['summary']}")
    print(f"\n  Phase 1 - Detection: {explanation['phases']['detection']['trigger_type']}")
    print(f"  Phase 2 - Classification: {explanation['phases']['classification']['predicted_type']} ({explanation['phases']['classification']['confidence']})")
    print(f"  Phase 3 - Diagnosis: {explanation['phases']['diagnosis']['root_cause']} ({explanation['phases']['diagnosis']['confidence']})")
    print(f"  Phase 4 - Decision: {explanation['phases']['decision']['selected_runbook_name']} (Risk: {explanation['phases']['decision']['risk_score']})")
    print(f"  Phase 5 - Outcome: {explanation['phases']['outcome']['outcome']} ({explanation['phases']['outcome']['total_duration_seconds']}s)")

    await close_db()
    print("\n" + "=" * 60)
    print("PHASE 6 COMPLETE!")
    print("=" * 60)


asyncio.run(test_phase6())