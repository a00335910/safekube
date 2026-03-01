"""Custom exceptions for SafeKube-Remediate."""


class SafeKubeError(Exception):
    """Base exception for all SafeKube errors."""
    pass


class TelemetryError(SafeKubeError):
    """Error collecting telemetry data from the cluster."""
    pass


class IncidentBuildError(SafeKubeError):
    """Error building or correlating an incident bundle."""
    pass


class ClassificationError(SafeKubeError):
    """Error during incident classification."""
    pass


class DiagnosisError(SafeKubeError):
    """Error during root cause diagnosis."""
    pass


class PolicyViolationError(SafeKubeError):
    """Proposed action violates policy rules."""

    def __init__(self, message: str, rule: str = ""):
        super().__init__(message)
        self.rule = rule


class ExecutionError(SafeKubeError):
    """Error executing a remediation action."""
    pass


class VerificationError(SafeKubeError):
    """Error during post-execution verification."""
    pass


class RollbackError(SafeKubeError):
    """Error during rollback - requires human escalation."""
    pass