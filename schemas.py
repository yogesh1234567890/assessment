# app/schemas.py
from pydantic import BaseModel

class SubmissionRequest(BaseModel):
    submission_id: str
    payload: dict

class SubmissionResponse(BaseModel):
    submission_id: str
    status: str            # accepted | duplicate_inflight | duplicate_finished
    request_id: str
    response_hash: str | None = None
    timestamp: str | None = None
    note: str | None = None
