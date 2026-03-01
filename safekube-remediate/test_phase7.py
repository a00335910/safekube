"""Test all 3 novel contributions: Hallucination Detection, Conflict Detection, Cost-Aware Selection."""

import asyncio
from src.common.database import init_db, close_db
from src.diagnosis.validator import DiagnosisValidator
from src.decision.conflict_detector import ConflictDetector
from src.decision.risk_scorer import RiskScorer


async def test_all():
    await init_db()

    print("=" * 70)
    print("TESTING NOVEL CONTRIBUTIONS")
    print("=" * 70)

    # ── 1. HALLUCINATION DETECTION ──
    print("\n" + "=" * 70)
    print("TEST 1: LLM HALLUCINATION DETECTION")
    print("=" * 70)

    validator = DiagnosisValidator()

    # Test 1a: Valid diagnosis (should pass)
    print("\n--- Test 1a: Valid diagnosis (OOMKilled with matching evidence) ---")
    valid_diagnosis = {
        "root_cause": "RESOURCE_MISCONFIGURATION",
        "confidence": 0.85,
        "reasoning_chain": ["Memory limit too low", "OOMKilled termination"],
    }
    valid_incident = {
        "id": "test-valid",
        "affected_service": "cartservice",
        "namespace": "staging",
        "pod_status_reason": "CrashLoopBackOff",
        "termination_reason": "OOMKilled",
    }
    result = await validator.validate(valid_diagnosis, valid_incident)
    print(f"  Action: {result['action']}")
    print(f"  Validated: {result['validated']}")
    print(f"  Evidence found: {result['evidence_found']}")
    print(f"  Confidence: {result['original_confidence']} -> {result['adjusted_confidence']}")
    print(f"  Hallucination flags: {result['hallucination_flags']}")

    # Test 1b: Hallucinated diagnosis (DNS_FAILURE but no DNS evidence)
    print("\n--- Test 1b: Hallucinated diagnosis (DNS_FAILURE but no DNS evidence) ---")
    hallucinated_diagnosis = {
        "root_cause": "DNS_FAILURE",
        "confidence": 0.80,
        "reasoning_chain": ["DNS might be down", "Possible network issue"],
    }
    hallucinated_incident = {
        "id": "test-hallucination",
        "affected_service": "cartservice",
        "namespace": "staging",
        "pod_status_reason": "CrashLoopBackOff",
        "termination_reason": "OOMKilled",
    }
    result = await validator.validate(hallucinated_diagnosis, hallucinated_incident)
    print(f"  Action: {result['action']}")
    print(f"  Validated: {result['validated']}")
    print(f"  Original root cause: {result['original_root_cause']}")
    print(f"  Adjusted root cause: {result['adjusted_root_cause']}")
    print(f"  Confidence: {result['original_confidence']} -> {result['adjusted_confidence']}")
    print(f"  Hallucination flags: {result['hallucination_flags']}")

    # ── 2. CONFLICT DETECTION ──
    print("\n" + "=" * 70)
    print("TEST 2: CONCURRENT CONFLICT DETECTION")
    print("=" * 70)

    detector = ConflictDetector()

    # Test 2a: No conflicts
    print("\n--- Test 2a: No active actions (should proceed) ---")
    result = await detector.check_conflicts("cartservice", "staging", "increase_memory", "inc-001")
    print(f"  Has conflict: {result['has_conflict']}")
    print(f"  Action: {result['action']}")

    # Register an active action
    detector.register_action("cartservice", "staging", "increase_memory", "inc-001", "RB-004")

    # Test 2b: Same service conflict
    print("\n--- Test 2b: Same service already being remediated ---")
    result = await detector.check_conflicts("cartservice", "staging", "scale_up", "inc-002")
    print(f"  Has conflict: {result['has_conflict']}")
    print(f"  Action: {result['action']}")
    for c in result["conflicts"]:
        print(f"  [{c['severity']}] {c['message']}")

    # Test 2c: Contradictory actions
    print("\n--- Test 2c: Contradictory action (rollback vs increase_memory) ---")
    result = await detector.check_conflicts("cartservice", "staging", "rollback", "inc-003")
    print(f"  Has conflict: {result['has_conflict']}")
    print(f"  Action: {result['action']}")
    for c in result["conflicts"]:
        print(f"  [{c['severity']}] {c['message']}")

    # Test 2d: Different service, same namespace resource contention
    detector.register_action("frontend", "staging", "scale_up", "inc-004", "RB-003")
    print("\n--- Test 2d: Resource contention (two services scaling in same namespace) ---")
    result = await detector.check_conflicts("productcatalogservice", "staging", "increase_cpu", "inc-005")
    print(f"  Has conflict: {result['has_conflict']}")
    print(f"  Action: {result['action']}")
    for c in result["conflicts"]:
        print(f"  [{c['severity']}] {c['message']}")

    # Test 2e: Active actions summary
    print("\n--- Active actions queue ---")
    active = detector.get_active_actions()
    for key, actions in active.items():
        for a in actions:
            print(f"  {key}: {a['action_type']} ({a['incident_id']}) age={a['age_seconds']:.0f}s")

    # ── 3. COST-AWARE RISK SCORING ──
    print("\n" + "=" * 70)
    print("TEST 3: COST-AWARE RISK SCORING (7-FACTOR FORMULA)")
    print("=" * 70)

    scorer = RiskScorer()

    # Compare same incident with different actions
    actions = [
        ("restart", "RB-001 Restart Pod"),
        ("increase_memory", "RB-004 Increase Memory"),
        ("scale_up", "RB-003 Scale Up"),
        ("restart_coredns", "RB-007 Restart CoreDNS"),
    ]

    print(f"\n  Same incident (OOMKILLED on cartservice), different actions:")
    print(f"  {'Action':<30} {'Cost':>6} {'Risk':>7} {'Tier':>5} {'Decision':<20}")
    print(f"  {'-'*70}")

    for action_type, name in actions:
        risk = scorer.score(
            classifier_confidence=0.60,
            remediation_confidence=0.85,
            action_risk_value=0.5,
            affected_service="cartservice",
            namespace="staging",
            action_type=action_type,
        )
        cost = risk["factor_breakdown"]["cost_impact"]["value"]
        print(f"  {name:<30} {cost:>6.3f} {risk['risk_score']:>7.4f} {risk['tier']:>5} {risk['tier_name']:<20}")

    # Show how cost shifts tier for expensive action in production
    print(f"\n  Same action (restart_coredns) in different namespaces:")
    print(f"  {'Namespace':<15} {'Cost':>6} {'Risk':>7} {'Tier':>5} {'Decision':<20}")
    print(f"  {'-'*55}")

    for ns in ["staging", "production"]:
        risk = scorer.score(
            classifier_confidence=0.60,
            remediation_confidence=0.70,
            action_risk_value=0.75,
            affected_service="coredns",
            namespace=ns,
            action_type="restart_coredns",
        )
        print(f"  {ns:<15} {risk['factor_breakdown']['cost_impact']['value']:>6.3f} "
              f"{risk['risk_score']:>7.4f} {risk['tier']:>5} {risk['tier_name']:<20}")

    await close_db()

    print("\n" + "=" * 70)
    print("ALL NOVEL CONTRIBUTION TESTS COMPLETE")
    print("=" * 70)


asyncio.run(test_all())
