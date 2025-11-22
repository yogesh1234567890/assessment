# Distributed Submission System  
## FastAPI + Redis Streams + Deduplication + Worker + Deterministic Replay

This project demonstrates a **high-throughput, fault-tolerant ingestion pipeline** using:

- **FastAPI** (API ingestion)
- **Redis Streams** (buffer + work queue)
- **Redis SETNX** (idempotency & dedupe)
- **Postgres** (final durable storage)
- **Worker Service** (async consumer group)
- **Deterministic Replay Engine** (consistent audit rebuilds)
- **Non-Deterministic Replay Simulation** (debugging inconsistent audits)

It solves common distributed-system challenges:

 Preventing duplicate submissions  
 Ensuring exactly-once effects  
 Avoiding DB race conditions  
 Recovering final system state deterministically  

---

# Features

### **1. API Ingestion with Guaranteed Idempotency**
- Deduplication key: `dedupe:{submission_id}:{payload_hash}`
- First request is queued  
- Duplicates receive `duplicate_inflight` or cached `duplicate_finished`

### **2. Asynchronous Worker Using Redis Consumer Groups**
- Reads from stream  
- Writes to Postgres using `ON CONFLICT DO NOTHING`  
- Stores result into Redis for fast duplicate lookups

### **3. Deterministic Replay Engine**
Endpoint: `/replay`  
- Sorts events by `(timestamp, id)`  
- Applies pure logic  
- Produces identical output on every run  
- Returns checksum for audit validation

### **4. Non-Deterministic Replay Simulation**
Endpoint: `/replay_non_deterministic`  
- Random ordering  
- Shared mutable state  
- Produces inconsistent results (replicates audit issues)

---

# File Structure

### **1. docker-compose.yml**
- The docker compose file runs postgres database,redis server and a redis worker to track the tasks


### **2. database configurations**
- models.py contains a table to store data coming from users. 
- db.py is the configuration for the database. 
- schemas.py is the pydantic models for data verification.

### **3. main.py**
Endpoint: `/submit`  
- Gets submissions from user 
- Sets Key on Redis and passes the data to the worker
- Checks if duplicate exists and if exists return duplicate response

Endpoint: `/replay`  
- Sorts events by `(timestamp, id)`  
- Applies pure logic  
- Produces identical output on every run  
- Returns checksum for audit validation

Endpoint: `/replay_non_deterministic`  
- Replicates the issue found by the customer  
- Produces different output on every run  


---

# Steps to Run

### **1. Clone the project**
```
git clone
```

### **2. Build Project on Docker**
```
docker compose up --build
```

### **2. Connect to the container**
```
docker compose ps
```
Copy the project-app container Id

```
docker compose exec -it <container_id> bash
```
Run test_concurrent.py to test concurrent data insertion

```python
python test_concurrent.py
```

Navigate to http://localhost:8000/docs for the endpoints

```
/replay
/replay_non_deterministic
```
These endpoints can be used to verify the data integrity.

---