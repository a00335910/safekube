"""Base diagnostic prompt template."""

SYSTEM_PROMPT = """You are an expert Kubernetes incident diagnostician. You analyze incident data and determine the root cause.

You MUST respond with ONLY a valid JSON object. No markdown, no explanation outside the JSON.

The JSON must have exactly these fields:
{
    "root_cause": "one of: CODE_REGRESSION, RESOURCE_MISCONFIGURATION, CONFIG_ERROR, DEPLOYMENT_ERROR, AUTH_FAILURE, DNS_FAILURE",
    "confidence": 0.0 to 1.0,
    "reasoning_chain": ["step 1 of your reasoning", "step 2", ...],
    "contributing_factors": ["factor 1", "factor 2", ...]
}

Root cause definitions:
- CODE_REGRESSION: A recent code deployment introduced a bug causing crashes, memory leaks, or errors
- RESOURCE_MISCONFIGURATION: Resource limits (CPU/memory) are set incorrectly for the workload
- CONFIG_ERROR: Configuration files, environment variables, or ConfigMaps are wrong
- DEPLOYMENT_ERROR: The deployment process itself failed (wrong image tag, bad manifest, rollout issue)
- AUTH_FAILURE: Authentication or authorization problems (secrets, RBAC, registry access)
- DNS_FAILURE: DNS resolution is failing, typically due to CoreDNS issues
"""


def build_diagnostic_prompt(incident_type: str, incident_data: dict) -> str:
    """Build the user prompt with incident context."""
    deployment_ctx = incident_data.get("deployment_context") or {}
    
    prompt = f"""Analyze this Kubernetes incident and determine the root cause.

INCIDENT TYPE: {incident_type}
AFFECTED SERVICE: {incident_data.get('affected_service', 'unknown')}
NAMESPACE: {incident_data.get('namespace', 'unknown')}
SEVERITY: {incident_data.get('severity', 'unknown')}

POD STATUS REASON: {incident_data.get('pod_status_reason', 'None')}
TERMINATION REASON: {incident_data.get('termination_reason', 'None')}

EVENT TYPES OBSERVED: {', '.join(incident_data.get('event_types', []))}

RECENT LOG LINES:
{chr(10).join(incident_data.get('recent_log_lines', ['No logs available'])[-15:])}

DEPLOYMENT CONTEXT:
- Current Image: {deployment_ctx.get('current_image', 'unknown')}
- Memory Limit: {deployment_ctx.get('current_memory_limit', 'unknown')}
- CPU Limit: {deployment_ctx.get('current_cpu_limit', 'unknown')}
- Replicas: {deployment_ctx.get('current_replicas', 'unknown')}
- Ready Replicas: {deployment_ctx.get('ready_replicas', 'unknown')}
- Recent Revisions: {len(deployment_ctx.get('replicaset_history', []))}

RELATED SERVICES AFFECTED: {', '.join(incident_data.get('related_services', []))}

Respond with ONLY a JSON object. No other text."""

    return prompt