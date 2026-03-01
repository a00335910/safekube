"""Pydantic schemas for API request/response validation."""

from pydantic import BaseModel, Field
from datetime import datetime
from typing import Optional


# ── Telemetry Schemas ──

class TelemetrySignal(BaseModel):
    """A single telemetry signal from the cluster."""
    telemetry_type: str
    source_service: str
    source_pod: Optional[str] = None
    namespace: str
    payload: dict
    raw_text: Optional[str] = None
    timestamp: datetime


# ── Incident Schemas ──

class IncidentBundle(BaseModel):
    """Complete incident bundle assembled by the Incident Builder."""
    id: str
    trigger_type: str
    severity: str
    status: str = "detected"
    affected_service: str
    affected_pod: Optional[str] = None
    namespace: str
    title: str
    description: Optional[str] = None

    # Correlated data
    correlated_signals: list[TelemetrySignal] = Field(default_factory=list)
    deployment_context: Optional[dict] = None
    related_services: list[str] = Field(default_factory=list)
    timeline: list[dict] = Field(default_factory=list)

    # Log lines for classifier input
    recent_log_lines: list[str] = Field(default_factory=list)
    event_types: list[str] = Field(default_factory=list)
    pod_status_reason: Optional[str] = None
    termination_reason: Optional[str] = None

    detected_at: datetime

    class Config:
        from_attributes = True


class IncidentResponse(BaseModel):
    """API response for incident queries."""
    id: str
    trigger_type: str
    severity: str
    status: str
    affected_service: str
    title: str
    detected_at: datetime
    resolved_at: Optional[datetime] = None


# ── Health Check ──

class HealthResponse(BaseModel):
    """Standard health check response."""
    status: str = "ok"
    component: str
    version: str = "0.1.0"
    timestamp: datetime