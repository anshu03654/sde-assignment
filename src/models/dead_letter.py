import uuid

from sqlalchemy import Column, DateTime, Integer, String, Text, func
from sqlalchemy.dialects.postgresql import JSONB, UUID

from src.models.base import Base


class DeadLetter(Base):
    """Terminal failures, kept with their full payload so they can be replayed."""

    __tablename__ = "dead_letters"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    interaction_id = Column(UUID(as_uuid=True), nullable=True)
    source = Column(String(30), nullable=False)
    payload = Column(JSONB, nullable=False)
    error = Column(Text, nullable=True)
    attempts = Column(Integer, nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    replayed_at = Column(DateTime(timezone=True), nullable=True)

    __table_args__ = ()
