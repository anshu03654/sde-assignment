import enum
import uuid

from sqlalchemy import Column, DateTime, Index, Integer, String, Text, UniqueConstraint, func
from sqlalchemy.dialects.postgresql import JSONB, UUID

from src.models.base import Base


class StepName(str, enum.Enum):
    ANALYSIS = "analysis"
    RECORDING = "recording"


class StepStatus(str, enum.Enum):
    PENDING = "pending"      # eligible once scheduled_at passes
    ENQUEUED = "enqueued"    # handed to Celery, not yet picked up
    RUNNING = "running"      # claimed by a worker, protected by lease
    DEFERRED = "deferred"    # pushed to the future (rate-limit denial)
    SUCCEEDED = "succeeded"
    DEAD = "dead"            # attempts exhausted, payload in dead_letters


class PipelineStep(Base):
    """Source of truth for post-call work. Celery/Redis is transport only:
    anything lost in transit is recoverable from this table."""

    __tablename__ = "pipeline_steps"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    interaction_id = Column(UUID(as_uuid=True), nullable=False)
    customer_id = Column(UUID(as_uuid=True), nullable=False)
    campaign_id = Column(UUID(as_uuid=True), nullable=False)
    step = Column(String(30), nullable=False)
    status = Column(String(15), nullable=False, server_default=StepStatus.PENDING.value)
    lane = Column(String(10), nullable=True)
    attempt = Column(Integer, nullable=False, server_default="0")
    max_attempts = Column(Integer, nullable=False, server_default="6")
    scheduled_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    lease_expires_at = Column(DateTime(timezone=True), nullable=True)
    payload = Column(JSONB, nullable=False, server_default="{}")
    last_error = Column(Text, nullable=True)
    celery_task_id = Column(String(255), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)
    completed_at = Column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        UniqueConstraint("interaction_id", "step", name="uq_pipeline_steps_interaction_step"),
        Index("ix_pipeline_steps_status_scheduled", "status", "scheduled_at"),
    )
