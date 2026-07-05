from sqlalchemy import Column, DateTime, Integer, func
from sqlalchemy.dialects.postgresql import JSONB, UUID

from src.models.base import Base

DEFAULT_HOT_DISPOSITIONS = ["rebook_confirmed", "demo_booked", "escalation_needed"]


class CustomerConfig(Base):
    """Per-customer processing behaviour, changeable at runtime (no deploy).
    reserved_tpm is the guaranteed tokens/minute slice this customer bought."""

    __tablename__ = "customer_config"

    customer_id = Column(UUID(as_uuid=True), primary_key=True)
    reserved_tpm = Column(Integer, nullable=False, server_default="0")
    hot_dispositions = Column(
        JSONB, nullable=False,
        server_default='["rebook_confirmed", "demo_booked", "escalation_needed"]',
    )
    config = Column(JSONB, nullable=False, server_default="{}")
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )
