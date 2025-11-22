# app/models.py
from sqlalchemy import Column, Integer, String, JSON, UniqueConstraint
from db import Base

class Submission(Base):
    __tablename__ = "submissions"

    id = Column(Integer, primary_key=True)
    submission_id = Column(String, index=True, nullable=False)
    payload = Column(JSON, nullable=False)
    response_hash = Column(String, nullable=False)

    __table_args__ = (UniqueConstraint("submission_id", name="uq_submission_id"),)
