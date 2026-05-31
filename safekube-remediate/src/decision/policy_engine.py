"""Policy Engine - immutable gatekeeper for remediation actions."""

import yaml
from datetime import datetime, timezone
from src.common.logger import get_logger
from src.common.database import async_session
from src.common.models import Incident
from sqlalchemy import select, func, and_

logger = get_logger("decision.policy_engine")


class PolicyEngine:
    """Validates proposed actions against safety policies. Can only say yes or no."""

    def __init__(self):
        self.policies = self._load_policies()

    def _load_policies(self) -> dict:
        with open("config/policy_rules.yaml") as f:
            data = yaml.safe_load(f)
        return data["policy"]

    def reload(self):
        """Hot-reload policies from YAML."""
        self.policies = self._load_policies()
        logger.info("Policies reloaded", extra={"incident_id": None})

    async def validate(self, action: dict, incident_data: dict) -> dict:
        """Validate a proposed action against all policies.

        Args:
            action: The proposed remediation (LLM action dict with type, target_deployment, namespace, parameters)
            incident_data: The incident context

        Returns:
            dict with: allowed (bool), reason (str), violated_rule (str or None)
        """
        namespace = incident_data.get("namespace", "")
        # action is the LLM-output action dict: {type, target_deployment, namespace, parameters}
        action_type = action.get("type", "")
        service = action.get("target_deployment", incident_data.get("affected_service", ""))

        # Check 1: Namespace whitelist
        if namespace not in self.policies["namespace_whitelist"]:
            return self._deny(
                f"Namespace '{namespace}' is not in the whitelist",
                "namespace_whitelist"
            )

        # Check 2: Protected resources
        if action_type in ("modify_secret", "modify_rbac", "modify_pv"):
            return self._deny(
                f"Action type '{action_type}' touches protected resources",
                "protected_resources"
            )

        # Check 3: Scaling limits
        if action_type == "scale_up":
            deployment_ctx = incident_data.get("deployment_context") or {}
            current_replicas = deployment_ctx.get("current_replicas", 1)
            max_multiplier = self.policies["scaling_limits"]["max_multiplier"]
            max_replicas = self.policies["scaling_limits"]["max_replicas"]
            new_replicas = current_replicas + action.get("parameters", {}).get("increment", 1)

            if new_replicas > current_replicas * max_multiplier:
                return self._deny(
                    f"Scale to {new_replicas} exceeds {max_multiplier}x limit (current: {current_replicas})",
                    "scaling_max_multiplier"
                )
            if new_replicas > max_replicas:
                return self._deny(
                    f"Scale to {new_replicas} exceeds max replicas ({max_replicas})",
                    "scaling_max_replicas"
                )

        # Check 4: Rate limits
        rate_check = await self._check_rate_limits(service, namespace)
        if not rate_check["allowed"]:
            return rate_check

        # Check 5: Freeze windows
        freeze_check = self._check_freeze_windows()
        if not freeze_check["allowed"]:
            return freeze_check

        # All checks passed
        logger.info(
            f"Policy ALLOWED: {action_type} on {service} in {namespace}",
            extra={"incident_id": incident_data.get("id")},
        )
        return {"allowed": True, "reason": "All policy checks passed", "violated_rule": None}

    async def _check_rate_limits(self, service: str, namespace: str) -> dict:
        """Check per-deployment and per-namespace rate limits."""
        from datetime import timedelta

        one_hour_ago = datetime.now(timezone.utc) - timedelta(hours=1)
        per_deploy_limit = self.policies["rate_limits"]["per_deployment_per_hour"]
        per_ns_limit = self.policies["rate_limits"]["per_namespace_per_hour"]

        async with async_session() as session:
            # Count recent actions for this deployment
            result = await session.execute(
                select(func.count(Incident.id)).where(
                    and_(
                        Incident.affected_service == service,
                        Incident.status.in_(["executing", "resolved", "rolled_back"]),
                        Incident.detected_at >= one_hour_ago,
                    )
                )
            )
            deploy_count = result.scalar() or 0

            if deploy_count >= per_deploy_limit:
                return self._deny(
                    f"Rate limit: {deploy_count}/{per_deploy_limit} actions on {service} in last hour",
                    "rate_limit_per_deployment"
                )

            # Count recent actions for namespace
            result = await session.execute(
                select(func.count(Incident.id)).where(
                    and_(
                        Incident.namespace == namespace,
                        Incident.status.in_(["executing", "resolved", "rolled_back"]),
                        Incident.detected_at >= one_hour_ago,
                    )
                )
            )
            ns_count = result.scalar() or 0

            if ns_count >= per_ns_limit:
                return self._deny(
                    f"Rate limit: {ns_count}/{per_ns_limit} actions in namespace {namespace} in last hour",
                    "rate_limit_per_namespace"
                )

        return {"allowed": True, "reason": "Within rate limits", "violated_rule": None}

    def _check_freeze_windows(self) -> dict:
        """Check if current time falls within a freeze window."""
        now = datetime.now(timezone.utc)

        for window in self.policies.get("freeze_windows", []):
            start = datetime.fromisoformat(window["start"].replace("Z", "+00:00"))
            end = datetime.fromisoformat(window["end"].replace("Z", "+00:00"))

            if start <= now <= end:
                return self._deny(
                    f"Freeze window active: {window.get('reason', 'No reason given')} ({start} to {end})",
                    "freeze_window"
                )

        return {"allowed": True, "reason": "No freeze window active", "violated_rule": None}

    def _deny(self, reason: str, rule: str) -> dict:
        logger.warning(f"Policy DENIED: {reason} (rule: {rule})", extra={"incident_id": None})
        return {"allowed": False, "reason": reason, "violated_rule": rule}