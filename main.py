# app/main.py
import os
import json
import uuid
import random
import hashlib
from datetime import datetime
from fastapi import FastAPI
from redis import asyncio as aioredis
from pathlib import Path

from schemas import SubmissionRequest, SubmissionResponse

# ------------------------------
# Configuration
# ------------------------------
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")  # Redis connection URL
STREAM_KEY = os.getenv("STREAM_KEY", "submissions-stream")      # Redis Stream key for queued submissions
DEDUPE_PREFIX = "dedupe:"      # Redis key prefix for deduplication: dedupe:{submission_id}:{payload_hash} -> request_id
RESULT_PREFIX = "result:"      # Redis key prefix for finished results: result:{submission_id}:{payload_hash} -> JSON result

EVENT_FILE = Path(__file__).parent / "events.json"
EVENTS = json.loads(EVENT_FILE.read_text())

app = FastAPI(title="API -> Redis dedupe + stream")

@app.on_event("startup")
async def startup():
    # Create a Redis async client and store it in app.state for reuse
    app.state.redis = aioredis.from_url(REDIS_URL, decode_responses=True)

def canonical_payload_hash(payload: dict) -> str:
    """
    Computes a SHA256 hash of the payload using canonical JSON.
    Ensures that two JSON objects with same data but different ordering give the same hash.
    """
    s = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(s.encode()).hexdigest()

@app.post("/submit", response_model=SubmissionResponse)
async def submit(req: SubmissionRequest):
    """
    Handles submission requests with deduplication and queuing via Redis Streams.
    Use python test_concurrent.py to test concurrent submissions.
    """
    redis = app.state.redis
    request_id = str(uuid.uuid4())                  # Unique ID for this API request
    payload_hash = canonical_payload_hash(req.payload)  # Hash of the payload for deduplication
    timestamp = datetime.utcnow().isoformat()      # Current UTC timestamp

    # Redis keys
    dedupe_key = f"{DEDUPE_PREFIX}{req.submission_id}:{payload_hash}"  # Key to prevent duplicates
    result_key = f"{RESULT_PREFIX}{req.submission_id}:{payload_hash}"  # Key to store finished result

    # ------------------------------
    # Deduplication using Redis SETNX
    # ------------------------------
    # SETNX sets the key only if it does not exist
    # Returns True if key was set (first request), False if already exists (duplicate)
    # TTL is 7 days so that the dedupe info persists
    set_ok = await redis.set(dedupe_key, request_id, ex=60*60*24*7, nx=True)

    if set_ok:
        # First request: enqueue into Redis Stream for workers
        fields = {
            "submission_id": req.submission_id,
            "payload": json.dumps(req.payload, separators=(",", ":"), sort_keys=True),
            "payload_hash": payload_hash,
            "request_id": request_id,
            "timestamp": timestamp
        }
        # Add the submission to Redis Stream for workers to process asynchronously
        await redis.xadd(STREAM_KEY, fields)

        # Respond immediately that request is accepted and queued
        return SubmissionResponse(
            submission_id=req.submission_id,
            status="accepted",
            request_id=request_id,
            response_hash=None,
            timestamp=timestamp,
            note="enqueued"
        )

    # ------------------------------
    # Duplicate handling
    # ------------------------------

    # Check if worker already finished processing this submission
    existing = await redis.get(result_key)
    if existing:
        # Worker finished: return cached result
        data = json.loads(existing)
        return SubmissionResponse(
            submission_id=req.submission_id,
            status="duplicate_finished",
            request_id=data.get("request_id"),
            response_hash=data.get("response_hash"),
            timestamp=data.get("timestamp"),
            note="finished"
        )

    # Worker still processing: mark as inflight
    existing_request_id = await redis.get(dedupe_key)
    return SubmissionResponse(
        submission_id=req.submission_id,
        status="duplicate_inflight",
        request_id=existing_request_id,
        timestamp=None,
        note="inflight"
    )

def deterministic_replay(events):
    """
    Rebuild state deterministically:
    - Sort events deterministically
    - Apply pure functions
    - No randomness or external writes
    """
    # Stable, deterministic ordering
    events = sorted(events, key=lambda e: (e["timestamp"], e["id"]))

    state = {"total": 0}

    # Deterministic application logic
    for e in events:
        if e["type"] == "add":
            state["total"] += e["value"]
        elif e["type"] == "subtract":
            state["total"] -= e["value"]

    return state

def compute_checksum(state):
    """
    Sort keys + canonical JSON serialization
    Ensures same hash every time.
    """
    payload = json.dumps(state, sort_keys=True)
    return hashlib.sha256(payload.encode()).hexdigest()

@app.get("/replay")
def run_replay():
    """
    Story 1 solution:
    """
    state = deterministic_replay(EVENTS)
    checksum = compute_checksum(state)

    return {
        "state": state,
        "checksum": checksum,
        "note": "Deterministic replay executed successfully"
    }


@app.get("/replay_non_deterministic")
def run_replay_non_deterministic():
    """
    Story 1:
    Simulate inconsistent replay behavior:
    - Random shuffle
    - Mutating shared state
    - Not sorting events
    """

    temp_events = EVENTS.copy()

    random.shuffle(temp_events)

    if not hasattr(app.state, "bad_state"):
        app.state.bad_state = {"total": 0}

    state = app.state.bad_state

    for e in temp_events:
        if e["type"] == "add":
            state["total"] += e["value"]
        elif e["type"] == "subtract":
            state["total"] -= e["value"]

    checksum = compute_checksum(state)

    return {
        "state": state,
        "checksum": checksum,
        "note": "NON-DETERMINISTIC replay — results may change every run"
    }
