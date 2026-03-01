"""SQLAlchemy ORM models for all SafeKube database tables."""

import uuid
from datetime import datetime, timezone
from sqlalchemy import (
    String, Text, Integer, Float, Boolean, DateTime, JSON,
    ForeignKey, Index, Enum as SAEnum
)
from sqlalchemy.orm import Mapped, mapped_column, relationship
from src.common.database import Base
import enum


# ── Enums ──

class TelemetryType(str, enum.Enum):
    CONTAINER_LOG = "container_log"
    K8S_EVENT = "k8s_event"
    POD_STATUS = "pod_status"
    DEPLOYMENT_HISTORY = "deployment_history"
    RESOURCE_METRICS = "resource_metrics"


class IncidentTrigger(str, enum.Enum):
    OOMKILLED = "oomkilled"
    CRASHLOOP_BACKOFF = "crashloop_backoff"
    IMAGE_PULL_BACKOFF = "image_pull_backoff"
    READINESS_PROBE_FAIL = "readiness_probe_fail"
    LIVENESS_PROBE_FAIL = "liveness_probe_fail"
    DNS_FAILURE = "dns_failure"
    NETWORK_POLICY_BLOCK = "network_policy_block"
    RESOURCE_QUOTA_EXCEEDED = "resource_quota_exceeded"
    ERROR_RATE_SPIKE = "error_rate_spike"


class Severity(str, enum.Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class IncidentStatus(str, enum.Enum):
    DETECTED = "detected"
    CLASSIFYING = "classifying"
    DIAGNOSING = "diagnosing"
    DECIDING = "deciding"
    EXECUTING = "executing"
    VERIFYING = "verifying"
    RESOLVED = "resolved"
    ROLLED_BACK = "rolled_back"
    ESCALATED = "escalated"
    FAILED = "failed"


# ── Helper ──

def generate_uuid() -> str:
    return str(uuid.uuid4())


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


# ── Models ──

class RawTelemetry(Base):
    """Stores all raw telemetry signals collected from the cluster."""
    __tablename__ = "raw_telemetry"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=generate_uuid)
    telemetry_type: Mapped[str] = mapped_column(String(30), nullable=False, index=True)
    source_service: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    source_pod: Mapped[str] = mapped_column(String(255), nullable=True)
    namespace: Mapped[str] = mapped_column(String(255), nullable=False)
    payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    raw_text: Mapped[str] = mapped_column(Text, nullable=True)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)
    collected_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)

    __table_args__ = (
        Index("ix_telemetry_service_time", "source_service", "timestamp"),
        Index("ix_telemetry_type_time", "telemetry_type", "timestamp"),
    )


class Incident(Base):
    """An incident bundle assembled from correlated telemetry signals."""
    __tablename__ = "incidents"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=generate_uuid)
    trigger_type: Mapped[str] = mapped_column(String(50), nullable=False, index=True)
    severity: Mapped[str] = mapped_column(String(20), nullable=False)
    status: Mapped[str] = mapped_column(String(30), nullable=False, default=IncidentStatus.DETECTED.value)
    affected_service: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    affected_pod: Mapped[str] = mapped_column(String(255), nullable=True)
    namespace: Mapped[str] = mapped_column(String(255), nullable=False)
    title: Mapped[str] = mapped_column(String(500), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=True)

    # Correlated data assembled by the Incident Builder
    correlated_signals: Mapped[dict] = mapped_column(JSON, nullable=True)
    deployment_context: Mapped[dict] = mapped_column(JSON, nullable=True)
    related_services: Mapped[list] = mapped_column(JSON, nullable=True)
    timeline: Mapped[list] = mapped_column(JSON, nullable=True)

    # Timestamps
    detected_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    resolved_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)

    # Relationships
    signals: Mapped[list["IncidentSignal"]] = relationship(back_populates="incident", cascade="all, delete-orphan")

    __table_args__ = (
        Index("ix_incident_status_time", "status", "detected_at"),
    )


class IncidentSignal(Base):
    """Links raw telemetry signals to incidents (many-to-many)."""
    __tablename__ = "incident_signals"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=generate_uuid)
    incident_id: Mapped[str] = mapped_column(String(36), ForeignKey("incidents.id"), nullable=False, index=True)
    telemetry_id: Mapped[str] = mapped_column(String(36), ForeignKey("raw_telemetry.id"), nullable=False, index=True)
    relevance_score: Mapped[float] = mapped_column(Float, nullable=True)
    signal_role: Mapped[str] = mapped_column(String(50), nullable=True)  # "trigger", "correlated", "context"

    # Relationships
    incident: Mapped["Incident"] = relationship(back_populates="signals")
    telemetry: Mapped["RawTelemetry"] = relationship()