"""Diagnosis Validator - grounds LLM diagnosis against real cluster state.

Prevents hallucinated root causes by cross-checking claims against
actual telemetry signals from the Telemetry Ingestion Layer.
"""

import asyncio
from datetime import datetime, timezone, timedelta
from kubernetes import client, config
from sqlalchemy import select, and_, func
from src.common.database import async_session
from src.common.models import RawTelemetry
from src.common.logger import get_logger
from src.common.config import settings

logger = get_logger("diagnosis.validator")


# Evidence requirements per root cause
# Each root cause must have at least one matching evidence pattern
EVIDENCE_RULES = {
    "RESOURCE_MISCONFIGURATION": {
        "required_any": [
            {
                "name": "oom_termination",
                "check": "pod_status",
                "condition": lambda signals: any(
                    any(c.get("last_termination_reason") == "OOMKilled" or c.get("reason") == "OOMKilled"
                        for c in s.payload.get("containers", []))
                    for s in signals if s.telemetry_type == "pod_status"
                ),
            },
            {
                "name": "resource_events",
                "check": "k8s_event",
                "condition": lambda signals: any(
                    s.payload.get("reason") in ("OOMKilling", "Killing", "Evicted", "FailedScheduling")
                    for s in signals if s.telemetry_type == "k8s_event"
                ),
            },
            {
                "name": "memory_pressure_logs",
                "check": "container_log",
                "condition": lambda signals: any(
                    any(kw in line.lower() for kw in ["out of memory", "oom", "memory limit", "cannot allocate"])
                    for s in signals if s.telemetry_type == "container_log"
                    for line in s.payload.get("error_lines", [])
                ),
            },
            {
                "name": "crashloop_with_restarts",
                "check": "pod_status",
                "condition": lambda signals: any(
                    s.payload.get("restart_count", 0) > 0 and
                    any(c.get("reason") == "CrashLoopBackOff" for c in s.payload.get("containers", []))
                    for s in signals if s.telemetry_type == "pod_status"
                ),
            },
        ],
        "confidence_boost": 0.1,  # Boost if multiple evidence found
    },
    "CODE_REGRESSION": {
        "required_any": [
            {
                "name": "recent_deployment_change",
                "check": "deployment_history",
                "condition": lambda signals: any(
                    len(s.payload.get("replicaset_history", [])) >= 2
                    for s in signals if s.telemetry_type == "deployment_history"
                ),
            },
            {
                "name": "crash_after_start",
                "check": "pod_status",
                "condition": lambda signals: any(
                    any(c.get("state") == "terminated" and c.get("reason") == "Error"
                        for c in s.payload.get("containers", []))
                    for s in signals if s.telemetry_type == "pod_status"
                ),
            },
            {
                "name": "application_errors",
                "check": "container_log",
                "condition": lambda signals: any(
                    any(kw in line.lower() for kw in ["exception", "traceback", "panic", "fatal", "segfault"])
                    for s in signals if s.telemetry_type == "container_log"
                    for line in s.payload.get("error_lines", [])
                ),
            },
        ],
        "confidence_boost": 0.05,
    },
    "CONFIG_ERROR": {
        "required_any": [
            {
                "name": "env_or_config_errors",
                "check": "container_log",
                "condition": lambda signals: any(
                    any(kw in line.lower() for kw in [
                        "config", "environment variable", "no such file", "permission denied",
                        "missing required", "invalid configuration", "cannot read"
                    ])
                    for s in signals if s.telemetry_type == "container_log"
                    for line in s.payload.get("error_lines", [])
                ),
            },
            {
                "name": "exit_code_1",
                "check": "pod_status",
                "condition": lambda signals: any(
                    any(c.get("state") == "terminated" and c.get("reason") == "Error"
                        for c in s.payload.get("containers", []))
                    for s in signals if s.telemetry_type == "pod_status"
                ),
            },
            {
                "name": "crashloop_without_oom",
                "check": "pod_status",
                "condition": lambda signals: any(
                    any(c.get("reason") == "CrashLoopBackOff" for c in s.payload.get("containers", [])) and
                    not any(c.get("last_termination_reason") == "OOMKilled" for c in s.payload.get("containers", []))
                    for s in signals if s.telemetry_type == "pod_status"
                ),
            },
        ],
        "confidence_boost": 0.05,
    },
    "DEPLOYMENT_ERROR": {
        "required_any": [
            {
                "name": "image_pull_failure",
                "check": "pod_status",
                "condition": lambda signals: any(
                    any(c.get("reason") in ("ImagePullBackOff", "ErrImagePull")
                        for c in s.payload.get("containers", []))
                    for s in signals if s.telemetry_type == "pod_status"
                ),
            },
            {
                "name": "image_pull_event",
                "check": "k8s_event",
                "condition": lambda signals: any(
                    s.payload.get("reason") == "Failed" and
                    "pull" in (s.payload.get("message") or "").lower()
                    for s in signals if s.telemetry_type == "k8s_event"
                ),
            },
            {
                "name": "failed_create_event",
                "check": "k8s_event",
                "condition": lambda signals: any(
                    s.payload.get("reason") in ("FailedCreate", "FailedScheduling")
                    for s in signals if s.telemetry_type == "k8s_event"
                ),
            },
        ],
        "confidence_boost": 0.1,
    },
    "AUTH_FAILURE": {
        "required_any": [
            {
                "name": "auth_error_logs",
                "check": "container_log",
                "condition": lambda signals: any(
                    any(kw in line.lower() for kw in [
                        "unauthorized", "forbidden", "authentication", "401", "403", "permission"
                    ])
                    for s in signals if s.telemetry_type == "container_log"
                    for line in s.payload.get("error_lines", [])
                ),
            },
            {
                "name": "auth_event",
                "check": "k8s_event",
                "condition": lambda signals: any(
                    "unauthorized" in (s.payload.get("message") or "").lower() or
                    "forbidden" in (s.payload.get("message") or "").lower()
                    for s in signals if s.telemetry_type == "k8s_event"
                ),
            },
        ],
        "confidence_boost": 0.1,
    },
    "DNS_FAILURE": {
        "required_any": [
            {
                "name": "dns_error_logs",
                "check": "container_log",
                "condition": lambda signals: any(
                    any(kw in line.lower() for kw in [
                        "dns", "no such host", "name resolution", "getaddrinfo",
                        "could not resolve", "nxdomain", "servfail"
                    ])
                    for s in signals if s.telemetry_type == "container_log"
                    for line in s.payload.get("error_lines", [])
                ),
            },
            {
                "name": "coredns_not_running",
                "check": "cluster_state",
                "condition": lambda signals: True,  # Checked separately via K8s API
            },
        ],
        "confidence_boost": 0.15,
    },
}


class DiagnosisValidator:
    """Validates LLM diagnosis against observable cluster evidence.

    Prevents hallucinated root causes by requiring at least one
    evidence pattern to match actual telemetry data.
    """

    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.apps_v1 = client.AppsV1Api()

    async def validate(
        self,
        diagnosis: dict,
        incident_data: dict,
    ) -> dict:
        """Validate a diagnosis against real telemetry.

        Args:
            diagnosis: Output from DiagnosisAgent (root_cause, confidence, reasoning_chain)
            incident_data: Incident bundle with service, namespace, etc.

        Returns:
            dict with:
                - validated: bool (pass/fail)
                - original_root_cause: str
                - adjusted_root_cause: str (may change if evidence contradicts)
                - original_confidence: float
                - adjusted_confidence: float
                - evidence_found: list of matched evidence names
                - evidence_missing: list of expected but missing evidence
                - hallucination_flags: list of specific contradictions
                - action: "pass" | "adjust" | "reject"
        """
        root_cause = diagnosis["root_cause"]
        confidence = diagnosis["confidence"]
        service = incident_data.get("affected_service", "unknown")
        namespace = incident_data.get("namespace", "staging")
        incident_id = incident_data.get("id", "unknown")

        logger.info(
            f"Validating diagnosis: {root_cause} ({confidence}) for {service}",
            extra={"incident_id": incident_id},
        )

        # Fetch recent telemetry for this service
        signals = await self._fetch_recent_telemetry(service, namespace)

        result = {
            "original_root_cause": root_cause,
            "original_confidence": confidence,
            "adjusted_root_cause": root_cause,
            "adjusted_confidence": confidence,
            "evidence_found": [],
            "evidence_missing": [],
            "hallucination_flags": [],
            "signals_checked": len(signals),
        }

        # Get evidence rules for this root cause
        rules = EVIDENCE_RULES.get(root_cause)
        if not rules:
            logger.warning(
                f"No evidence rules for root cause: {root_cause}",
                extra={"incident_id": incident_id},
            )
            result["validated"] = True
            result["action"] = "pass"
            result["note"] = "No validation rules defined for this root cause"
            return result

        # Check each evidence pattern
        evidence_matched = []
        evidence_missed = []

        for evidence in rules["required_any"]:
            # Special handling for cluster state checks
            if evidence["check"] == "cluster_state":
                if root_cause == "DNS_FAILURE":
                    dns_down = await self._check_coredns_down()
                    if dns_down:
                        evidence_matched.append(evidence["name"])
                    else:
                        evidence_missed.append(evidence["name"])
                continue

            try:
                if evidence["condition"](signals):
                    evidence_matched.append(evidence["name"])
                else:
                    evidence_missed.append(evidence["name"])
            except Exception as e:
                logger.warning(
                    f"Evidence check failed for {evidence['name']}: {e}",
                    extra={"incident_id": incident_id},
                )
                evidence_missed.append(evidence["name"])

        result["evidence_found"] = evidence_matched
        result["evidence_missing"] = evidence_missed

        # Decision logic
        if len(evidence_matched) >= 1:
            # At least one evidence matches — diagnosis grounded
            result["validated"] = True
            result["action"] = "pass"

            # Confidence boost for multiple evidence
            if len(evidence_matched) >= 2:
                boost = rules.get("confidence_boost", 0.05)
                result["adjusted_confidence"] = min(confidence + boost, 1.0)
                logger.info(
                    f"Diagnosis VALIDATED with {len(evidence_matched)} evidence points. "
                    f"Confidence boosted: {confidence:.3f} -> {result['adjusted_confidence']:.3f}",
                    extra={"incident_id": incident_id},
                )
            else:
                logger.info(
                    f"Diagnosis VALIDATED with {len(evidence_matched)} evidence point.",
                    extra={"incident_id": incident_id},
                )

        elif len(evidence_matched) == 0 and len(signals) > 0:
            # No evidence found but we have telemetry — possible hallucination
            result["hallucination_flags"].append(
                f"LLM diagnosed {root_cause} but no supporting evidence found in "
                f"{len(signals)} telemetry signals"
            )

            # Try to find what the evidence actually suggests
            alternative = await self._find_alternative_diagnosis(signals)

            if alternative:
                result["hallucination_flags"].append(
                    f"Evidence suggests {alternative['root_cause']} instead of {root_cause}"
                )
                result["adjusted_root_cause"] = alternative["root_cause"]
                result["adjusted_confidence"] = max(confidence * 0.5, 0.3)  # Halve confidence
                result["validated"] = False
                result["action"] = "adjust"
                logger.warning(
                    f"HALLUCINATION DETECTED: {root_cause} -> adjusted to {alternative['root_cause']}. "
                    f"Confidence: {confidence:.3f} -> {result['adjusted_confidence']:.3f}",
                    extra={"incident_id": incident_id},
                )
            else:
                # No alternative either — heavily penalize confidence
                result["adjusted_confidence"] = max(confidence * 0.4, 0.2)
                result["validated"] = False
                result["action"] = "reject"
                logger.warning(
                    f"HALLUCINATION DETECTED: {root_cause} has no evidence. "
                    f"No alternative found. Rejecting with confidence {result['adjusted_confidence']:.3f}",
                    extra={"incident_id": incident_id},
                )

        else:
            # No telemetry available — can't validate
            result["validated"] = True
            result["action"] = "pass"
            result["adjusted_confidence"] = confidence * 0.7
            result["note"] = "No telemetry available for validation"

        return result

    async def _fetch_recent_telemetry(self, service: str, namespace: str) -> list:
        """Fetch telemetry signals from the last 15 minutes for this service."""
        window_start = datetime.now(timezone.utc) - timedelta(minutes=15)

        async with async_session() as session:
            result = await session.execute(
                select(RawTelemetry).where(
                    and_(
                        RawTelemetry.source_service == service,
                        RawTelemetry.namespace == namespace,
                        RawTelemetry.timestamp >= window_start,
                    )
                ).order_by(RawTelemetry.timestamp.desc()).limit(200)
            )
            return result.scalars().all()

    async def _check_coredns_down(self) -> bool:
        """Check if CoreDNS is scaled to 0 or has no ready pods."""
        loop = asyncio.get_event_loop()

        def _check():
            try:
                dep = self.apps_v1.read_namespaced_deployment("coredns", "kube-system")
                return (dep.status.ready_replicas or 0) == 0
            except Exception:
                return False

        return await loop.run_in_executor(None, _check)

    async def _find_alternative_diagnosis(self, signals: list) -> dict | None:
        """Scan signals for evidence matching any other root cause."""
        for rc_name, rules in EVIDENCE_RULES.items():
            matched = 0
            for evidence in rules["required_any"]:
                if evidence["check"] == "cluster_state":
                    continue
                try:
                    if evidence["condition"](signals):
                        matched += 1
                except Exception:
                    pass

            if matched >= 1:
                return {"root_cause": rc_name, "evidence_count": matched}

        return None