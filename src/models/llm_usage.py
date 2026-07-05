from sqlalchemy import BigInteger, Column, DateTime, Float, Index, Integer, String, func
from sqlalchemy.dialects.postgresql import UUID

from src.models.base import Base


class LLMUsage(Base):
    """One row per LLM call: every token traceable to a customer, campaign,
    and interaction, for billing and debugging (Constraint 3)."""

    __tablename__ = "llm_usage"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    interaction_id = Column(UUID(as_uuid=True), nullable=False)
    customer_id = Column(UUID(as_uuid=True), nullable=False)
    campaign_id = Column(UUID(as_uuid=True), nullable=False)
    purpose = Column(String(20), nullable=False)  # 'analysis' | 'triage'
    provider = Column(String(50), nullable=True)
    model = Column(String(100), nullable=True)
    tokens_estimated = Column(Integer, nullable=True)
    tokens_used = Column(Integer, nullable=False)
    latency_ms = Column(Float, nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    __table_args__ = (
        Index("ix_llm_usage_customer_created", "customer_id", "created_at"),
        Index("ix_llm_usage_interaction", "interaction_id"),
    )
