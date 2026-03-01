"""Remediation Selector - chooses the best remediation action."""

import yaml
import json
from openai import OpenAI
from src.common.logger import get_logger
from src.common.config import settings

logger = get_logger("decision.selector")


class RemediationSelector:
    """Two-stage remediation selection: rule filter + LLM ranking."""

    def __init__(self):
        self.runbooks = self._load_runbooks()
        self.client = OpenAI(api_key=settings.openai_api_key)

    def _load_runbooks(self) -> list[dict]:
        with open("config/runbooks.yaml") as f:
            data = yaml.safe_load(f)
        return data["runbooks"]

    def select(self, root_cause: str, incident_data: dict, diagnosis: dict) -> dict:
        """Select the best remediation action.

        Stage 1: Filter runbooks by root cause
        Stage 2: LLM ranks the filtered options
        """
        # Stage 1: Rule-based filter
        candidates = [
            rb for rb in self.runbooks
            if root_cause in rb["applicable_root_causes"]
        ]

        if not candidates:
            logger.warning(
                f"No runbooks match root cause: {root_cause}. Using diagnostics only.",
                extra={"incident_id": incident_data.get("id")},
            )
            # Fall back to collect diagnostics
            candidates = [rb for rb in self.runbooks if rb["id"] == "RB-008"]

        logger.info(
            f"Stage 1: {len(candidates)} candidate runbooks for {root_cause}: "
            f"{[rb['id'] + ' ' + rb['name'] for rb in candidates]}",
            extra={"incident_id": incident_data.get("id")},
        )

        if len(candidates) == 1:
            selected = candidates[0]
            return {
                "selected_runbook": selected,
                "reasoning": f"Only matching runbook for {root_cause}: {selected['name']}",
                "confidence": 0.8,
                "alternatives": [],
            }

        # Stage 2: LLM-assisted ranking
        return self._llm_rank(candidates, root_cause, incident_data, diagnosis)

    def _llm_rank(self, candidates: list[dict], root_cause: str,
                   incident_data: dict, diagnosis: dict) -> dict:
        """Use LLM to rank candidate runbooks."""
        candidates_desc = "\n".join([
            f"- {rb['id']} ({rb['name']}): {rb['description']}. "
            f"Risk: {rb['risk_level']}. Action: {rb['action_type']}."
            for rb in candidates
        ])

        deployment_ctx = incident_data.get("deployment_context") or {}

        prompt = f"""You are selecting a remediation action for a Kubernetes incident.

ROOT CAUSE: {root_cause}
AFFECTED SERVICE: {incident_data.get('affected_service', 'unknown')}
SEVERITY: {incident_data.get('severity', 'unknown')}

DIAGNOSIS REASONING:
{json.dumps(diagnosis.get('reasoning_chain', []), indent=2)}

DEPLOYMENT CONTEXT:
- Image: {deployment_ctx.get('current_image', 'unknown')}
- Memory Limit: {deployment_ctx.get('current_memory_limit', 'unknown')}
- CPU Limit: {deployment_ctx.get('current_cpu_limit', 'unknown')}
- Replicas: {deployment_ctx.get('current_replicas', 'unknown')}

CANDIDATE RUNBOOKS:
{candidates_desc}

Rank these runbooks from best to worst for this specific incident.
Respond with ONLY a JSON object:
{{
    "ranked": ["RB-XXX", "RB-YYY", ...],
    "reasoning": "Why the top choice is best",
    "confidence": 0.0 to 1.0
}}"""

        try:
            response = self.client.chat.completions.create(
                model="gpt-4o-mini",
                messages=[
                    {"role": "system", "content": "You are a Kubernetes remediation expert. Respond with only valid JSON."},
                    {"role": "user", "content": prompt},
                ],
                temperature=0.1,
                max_tokens=300,
            )

            raw = response.choices[0].message.content.strip()
            # Clean markdown fences
            if raw.startswith("```"):
                raw = raw.split("\n", 1)[1] if "\n" in raw else raw[3:]
            if raw.endswith("```"):
                raw = raw.rsplit("```", 1)[0]

            result = json.loads(raw.strip())
            ranked_ids = result.get("ranked", [])

            # Map ranked IDs back to runbook objects
            id_to_rb = {rb["id"]: rb for rb in candidates}
            ranked_runbooks = [id_to_rb[rid] for rid in ranked_ids if rid in id_to_rb]

            if not ranked_runbooks:
                ranked_runbooks = candidates

            selected = ranked_runbooks[0]
            alternatives = ranked_runbooks[1:]

            logger.info(
                f"Stage 2: Selected {selected['id']} ({selected['name']}). "
                f"Reasoning: {result.get('reasoning', 'N/A')}",
                extra={"incident_id": incident_data.get("id")},
            )

            return {
                "selected_runbook": selected,
                "reasoning": result.get("reasoning", "LLM ranking"),
                "confidence": min(max(float(result.get("confidence", 0.7)), 0.0), 1.0),
                "alternatives": [{"runbook": rb, "rank": i + 2} for i, rb in enumerate(alternatives)],
            }

        except Exception as e:
            logger.error(f"LLM ranking failed: {e}, using first candidate", extra={"incident_id": incident_data.get("id")})
            return {
                "selected_runbook": candidates[0],
                "reasoning": f"LLM ranking failed, defaulting to first match: {candidates[0]['name']}",
                "confidence": 0.5,
                "alternatives": [{"runbook": rb, "rank": i + 2} for i, rb in enumerate(candidates[1:])],
            }