# app/worker.py
import os
import asyncio
import json
import hashlib
from redis import asyncio as aioredis
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy import select
from db import AsyncSessionLocal, engine, Base
from models import Submission

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")  # Redis URL
STREAM_KEY = os.getenv("STREAM_KEY", "submissions-stream")      # Redis Stream key
GROUP_NAME = os.getenv("GROUP_NAME", "submissions-group")       # Redis Consumer Group
CONSUMER_NAME = os.getenv("CONSUMER_NAME", "worker-1")         # Name of this worker
RESULT_PREFIX = "result:"                                       # Redis key prefix for storing finished results
DEDUPE_PREFIX = "dedupe:"                                       # Redis key prefix for dedupe tracking
# ------------------------------
# Ensure Redis consumer group exists
# ------------------------------
async def ensure_group(redis):
    """
    Create a consumer group on the Redis stream if it doesn't exist.
    Using id="$" so only new messages are read by default.
    """
    try:
        await redis.xgroup_create(STREAM_KEY, GROUP_NAME, id="$", mkstream=True)
    except Exception:
        # Consumer group likely already exists; ignore errors
        pass

# ------------------------------
# Helper: hash payload string
# ------------------------------
def compute_hash_from_payload_str(payload_str: str) -> str:
    """
    Compute SHA256 hash from a canonical JSON string.
    """
    return hashlib.sha256(payload_str.encode()).hexdigest()

# ------------------------------
# Process a single message
# ------------------------------
async def process_message(session, redis, message_id, fields):
    """
    Handle a single Redis Stream message:
    - Idempotently insert into Postgres
    - Write result into Redis for API duplicate lookups
    - Acknowledge the message in the stream
    """
    submission_id = fields["submission_id"]
    payload_str = fields["payload"]          # canonical JSON string
    payload_hash = fields["payload_hash"]
    request_id = fields["request_id"]
    timestamp = fields["timestamp"]

    # ------------------------------
    # Idempotent upsert into Postgres
    # ------------------------------
    # ON CONFLICT DO NOTHING ensures duplicates are ignored
    stmt = insert(Submission).values(
        submission_id=submission_id,
        payload=json.loads(payload_str),
        response_hash=payload_hash
    ).on_conflict_do_nothing(index_elements=["submission_id"]).returning(Submission.id, Submission.response_hash)

    result = await session.execute(stmt)
    await session.commit()

    inserted_row = result.first()
    if inserted_row:
        # Row inserted successfully
        row_id = inserted_row.id
        response_hash = inserted_row.response_hash
    else:
        # Row already exists; fetch existing data
        q = await session.execute(select(Submission).where(Submission.submission_id == submission_id))
        existing = q.scalar_one()
        row_id = existing.id
        response_hash = existing.response_hash

    # ------------------------------
    # Store result in Redis for quick API duplicate lookup
    # ------------------------------
    result_key = f"{RESULT_PREFIX}{submission_id}:{payload_hash}"
    result_value = json.dumps({
        "id": row_id,
        "request_id": request_id,
        "response_hash": response_hash,
        "timestamp": timestamp
    })
    # TTL 7 days to keep result for dedupe/duplicate handling
    await redis.set(result_key, result_value, ex=60*60*24*7)

    # ------------------------------
    # Acknowledge message so it's removed from pending
    # ------------------------------
    await redis.xack(STREAM_KEY, GROUP_NAME, message_id)

# ------------------------------
# Main worker loop
# ------------------------------
async def worker_loop():
    """
    Continuously read messages from Redis Stream and process them.
    Uses a consumer group for multiple workers to share work.
    """
    redis = aioredis.from_url(REDIS_URL, decode_responses=True)
    await ensure_group(redis)

    while True:
        try:
            # Read up to 10 messages at a time, block 2s if none
            responses = await redis.xreadgroup(
                groupname=GROUP_NAME,
                consumername=CONSUMER_NAME,
                streams={STREAM_KEY: ">"}, 
                count=10,
                block=2000
            )
            if not responses:
                # Nothing to process; sleep briefly
                await asyncio.sleep(0.1)
                continue

            # Use an async DB session for batch processing messages
            async with AsyncSessionLocal() as session:
                for stream_key, messages in responses:
                    for message_id, fields in messages:
                        try:
                            # Process each message idempotently
                            await process_message(session, redis, message_id, fields)
                        except Exception as e:
                            # Log error but don't ack so message can be retried
                            print("processing error:", e)
        except Exception as e:
            # General worker loop error; sleep briefly and retry
            print("worker loop error:", e)
            await asyncio.sleep(1)

# ------------------------------
# Start worker
# ------------------------------
if __name__ == "__main__":
    import asyncio
    async def init_and_run():
        # Ensure DB tables exist
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        # Run worker loop forever
        await worker_loop()

    asyncio.run(init_and_run())
