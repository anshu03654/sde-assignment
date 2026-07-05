import uuid

from sqlalchemy import Column, DateTime, Index, Integer, String, Text, func
from sqlalchemy.dialects.postgresql import JSONB, UUID

from src.models.base import Base


class SignalDelivery(Base):
    """One row per downstream action (CRM push, lead stage, follow-up):
    dispatch with retry and status, never fire-and-forget."""

    __tablename__ = "signal_deliveries"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    interaction_id = Column(UUID(as_uuid=True), nullable=False)
    customer_id = Column(UUID(as_uuid=True), nullable=True)
    signal_type = Column(String(30), nullable=False)  # crm_push|lead_stage|whatsapp|callback
    status = Column(String(15), nullable=False, server_default="pending")  # pending|running|delivered|dead
    attempt = Column(Integer, nullable=False, server_default="0")
    max_attempts = Column(Integer, nullable=False, server_default="5")
    scheduled_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    payload = Column(JSONB, nullable=False, server_default="{}")
    last_error = Column(Text, nullable=True)
    delivered_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)

    __table_args__ = (
        Index("ix_signal_deliveries_due", "status", "scheduled_at"),
        Index("ix_signal_deliveries_interaction", "interaction_id"),
    )
