from sqlalchemy import BigInteger, Column, DateTime, Index, String, func
from sqlalchemy.dialects.postgresql import JSONB, UUID

from src.models.base import Base


class AuditEvent(Base):
    """Queryable audit trail: one row per pipeline event, keyed by interaction_id."""

    __tablename__ = "audit_events"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    interaction_id = Column(UUID(as_uuid=True), nullable=False)
    customer_id = Column(UUID(as_uuid=True), nullable=True)
    campaign_id = Column(UUID(as_uuid=True), nullable=True)
    step = Column(String(30), nullable=True)
    event_type = Column(String(60), nullable=False)
    severity = Column(String(10), nullable=False, server_default="info")
    detail = Column(JSONB, nullable=False, server_default="{}")
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    __table_args__ = (
        Index("ix_audit_events_interaction_created", "interaction_id", "created_at"),
        Index("ix_audit_events_severity_created", "severity", "created_at"),
    )
