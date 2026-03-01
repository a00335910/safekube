"""LLM-powered Diagnosis Agent for root cause analysis."""

import json
from openai import OpenAI
from src.common.logger import get_logger
from src.common.config import settings
from src.diagnosis.prompts.base_prompt import SYSTEM_PROMPT, build_diagnostic_prompt

logger = get_logger("diagnosis.agent")

VALID_ROOT_CAUSES = [
    "CODE_REGRESSION",
    "RESOURCE_MISCONFIGURATION",
    "CONFIG_ERROR",
    "DEPLOYMENT_ERROR",
    "AUTH_FAILURE",
    "DNS_FAILURE",
]


class DiagnosisAgent:
    """Determines root cause of incidents using LLM reasoning."""

    def __init__(self):
        self.client = OpenAI(api_key=settings.openai_api_key)
        self.model = "gpt-4o-mini"  # Cost-effective, fast, good enough for structured diagnosis

    def diagnose(self, incident_type: str, incident_data: dict) -> dict:
        """Analyze an incident and determine root cause.

        Args:
            incident_type: Classified incident type (e.g., "OOMKILLED")
            incident_data: Full incident bundle data

        Returns:
            dict with: root_cause, confidence, reasoning_chain, contributing_factors
        """
        logger.info(
            f"Diagnosing {incident_type} on {incident_data.get('affected_service')}",
            extra={"incident_id": incident_data.get("id")},
        )

        user_prompt = build_diagnostic_prompt(incident_type, incident_data)

        try:
            response = self.client.chat.completions.create(
                model=self.model,
                messages=[
                    {"role": "system", "content": SYSTEM_PROMPT},
                    {"role": "user", "content": user_prompt},
                ],
                temperature=0.1,  # Low temperature for consistent diagnostic reasoning
                max_tokens=500,
            )

            raw_response = response.choices[0].message.content.strip()
            diagnosis = self._parse_response(raw_response)

            # Validate root cause
            if diagnosis["root_cause"] not in VALID_ROOT_CAUSES:
                logger.warning(
                    f"Invalid root cause: {diagnosis['root_cause']}, retrying...",
                    extra={"incident_id": incident_data.get("id")},
                )
                diagnosis = self._retry_with_constraint(user_prompt)

            logger.info(
                f"Diagnosis: {diagnosis['root_cause']} (confidence: {diagnosis['confidence']})",
                extra={"incident_id": incident_data.get("id")},
            )

            return diagnosis

        except Exception as e:
            logger.error(f"Diagnosis failed: {e}", extra={"incident_id": incident_data.get("id")})
            return self._fallback_diagnosis(incident_type)

    def _parse_response(self, raw: str) -> dict:
        """Parse LLM response into structured diagnosis."""
        # Strip markdown code fences if present
        cleaned = raw.strip()
        if cleaned.startswith("```"):
            cleaned = cleaned.split("\n", 1)[1] if "\n" in cleaned else cleaned[3:]
        if cleaned.endswith("```"):
            cleaned = cleaned.rsplit("```", 1)[0]
        cleaned = cleaned.strip()

        diagnosis = json.loads(cleaned)

        # Ensure required fields
        return {
            "root_cause": diagnosis.get("root_cause", "CONFIG_ERROR"),
            "confidence": min(max(float(diagnosis.get("confidence", 0.5)), 0.0), 1.0),
            "reasoning_chain": diagnosis.get("reasoning_chain", []),
            "contributing_factors": diagnosis.get("contributing_factors", []),
        }

    def _retry_with_constraint(self, original_prompt: str) -> dict:
        """Retry with stricter constraints if first attempt had invalid output."""
        constraint = (
            f"\n\nIMPORTANT: root_cause MUST be exactly one of: {', '.join(VALID_ROOT_CAUSES)}. "
            "No other values are accepted."
        )

        try:
            response = self.client.chat.completions.create(
                model=self.model,
                messages=[
                    {"role": "system", "content": SYSTEM_PROMPT},
                    {"role": "user", "content": original_prompt + constraint},
                ],
                temperature=0.0,
                max_tokens=500,
            )
            return self._parse_response(response.choices[0].message.content.strip())
        except Exception:
            return self._fallback_diagnosis("UNKNOWN")

    def _fallback_diagnosis(self, incident_type: str) -> dict:
        """Provide a safe fallback diagnosis when LLM fails."""
        # Simple rule-based mapping as fallback
        fallback_map = {
            "OOMKILLED": "RESOURCE_MISCONFIGURATION",
            "CRASHLOOP_BACKOFF": "CONFIG_ERROR",
            "IMAGE_PULL_BACKOFF": "DEPLOYMENT_ERROR",
            "READINESS_PROBE_FAIL": "CONFIG_ERROR",
            "LIVENESS_PROBE_FAIL": "CONFIG_ERROR",
            "DNS_FAILURE": "DNS_FAILURE",
            "NETWORK_POLICY_BLOCK": "CONFIG_ERROR",
            "RESOURCE_QUOTA_EXCEEDED": "RESOURCE_MISCONFIGURATION",
        }

        return {
            "root_cause": fallback_map.get(incident_type, "CONFIG_ERROR"),
            "confidence": 0.3,
            "reasoning_chain": ["LLM diagnosis failed", "Using rule-based fallback"],
            "contributing_factors": ["Automated diagnosis unavailable"],
            "is_fallback": True,
        }