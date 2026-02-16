# Distributed Job Scheduler

A production-grade distributed job scheduler built in Java from scratch. Supports DAG-based task workflows, leader-elected scheduling, worker pool execution, retry with exponential backoff, per-task timeouts, dead letter queue, built-in web dashboard, and full fault tolerance.

## Docker Deployment (Recommended)

One command to run the entire system — scheduler, workers, dashboard, database, and ZooKeeper:

```bash
docker-compose up -d
```

| Service | Container | Port |
|---------|-----------|------|
| **Dashboard** | scheduler | [http://localhost](http://localhost) (port 80) |
| **REST API** | scheduler | http://localhost/api/* |
| PostgreSQL | postgres | 5432 |
| ZooKeeper | zookeeper | 2181 |
| Worker 1 | worker-1 | (internal) |
| Worker 2 | worker-2 | (internal) |

The dashboard is the entry point at **http://localhost** — no port number needed.

```bash
# View logs
docker-compose logs -f scheduler
docker-compose logs -f worker-1 worker-2

# Scale workers
docker-compose up -d --scale worker-1=1 --scale worker-2=1

# Stop everything
docker-compose down

# Stop and wipe data
docker-compose down -v
```

### Build the Image Separately
```bash
docker-compose build            # build all images
docker images | grep scheduler  # verify
```

## Local Development (without Docker)

### Prerequisites
- Java 17+
- Docker & Docker Compose (for Postgres + ZooKeeper only)

### 1. Start Infrastructure Only
```bash
docker run -d --name pg -e POSTGRES_DB=jobscheduler -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:16-alpine
docker run -d --name zk -p 2181:2181 zookeeper:3.9
```

### 2. Build
```bash
./gradlew build
```

### 3. Run Tests
```bash
./gradlew test
```
129 tests covering models, DAG validation, cron parsing, state machine transitions, DB repositories, cancel/pause/resume, timeouts, dead letter queue, and rate limiting.

### 4. Run Scheduler
```bash
./gradlew run
# or with env vars:
MODE=scheduler DB_URL=jdbc:postgresql://localhost:5432/jobscheduler ./gradlew run
```

### 5. Run Workers (in separate terminals)
```bash
MODE=worker WORKER_ID=worker-1 WORKER_PORT=9090 ./gradlew run
MODE=worker WORKER_ID=worker-2 WORKER_PORT=9091 ./gradlew run
```

### 6. Build Fat JAR
```bash
./gradlew fatJar
java -jar build/libs/distributed-job-scheduler-1.0.0-all.jar
```

## REST API

### Submit a Job
```bash
curl -X POST http://localhost:8080/api/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "ETL Pipeline",
    "schedule": "0 2 * * *",
    "tasks": [
      { "name": "extract",   "dependsOn": [],            "maxRetries": 3, "backoff": "EXPONENTIAL", "initialDelayMs": 10000, "timeoutMs": 300000 },
      { "name": "transform", "dependsOn": ["extract"],   "maxRetries": 2, "backoff": "LINEAR",      "initialDelayMs": 5000,  "timeoutMs": 600000 },
      { "name": "load",      "dependsOn": ["transform"], "maxRetries": 3, "backoff": "EXPONENTIAL", "initialDelayMs": 10000, "timeoutMs": 120000 }
    ]
  }'
```

> **`timeoutMs`** — optional per-task timeout in milliseconds (0 = no timeout). If a RUNNING task
> exceeds its timeout, the scheduler marks it failed and triggers retry. If retries are exhausted,
> the task is written to the **Dead Letter Queue**.

### List Jobs
```bash
curl http://localhost:8080/api/jobs
```

### Get Job Detail
```bash
curl http://localhost:8080/api/jobs/{jobId}
```

### Cancel a Job
Cancels all non-terminal tasks immediately. Already-completed tasks are unaffected.
```bash
curl -X POST http://localhost:8080/api/jobs/{jobId}/cancel
```

### Pause a Job
Demotes READY/RETRYING tasks back to PENDING. Running tasks finish naturally.
```bash
curl -X POST http://localhost:8080/api/jobs/{jobId}/pause
```

### Resume a Paused Job
Flips status back to RUNNING. The scheduler tick re-promotes eligible tasks.
```bash
curl -X POST http://localhost:8080/api/jobs/{jobId}/resume
```

### Dead Letter Queue
Tasks that permanently fail (retries exhausted or timed out) are logged to the DLQ
with full context — retry count, backoff strategy, timeout, last worker, and timestamps.

```bash
# List all DLQ entries
curl http://localhost:8080/api/dlq

# DLQ entries for a specific job
curl http://localhost:8080/api/dlq/{jobId}
```

### List Workers
```bash
curl http://localhost:8080/api/workers
```

### Health Check
```bash
curl http://localhost:8080/health
```

## Web Dashboard

A built-in single-page dashboard is served at **`http://localhost:8080/`** — no separate frontend build step needed.

### Features
| Feature | Description |
|---------|-------------|
| **Live Job List** | Auto-refreshing (3s) table with status badges, progress bars, and task counts |
| **Job Detail** | Click any job → full task table, DAG visualization, retry timeline |
| **Task DAG** | Canvas-based topological layout with color-coded nodes per state |
| **Job Submit Form** | Visual task builder with dependency wiring, or paste raw JSON |
| **Worker Pool** | Card grid showing each worker's status, host, port, and heartbeat |
| **Dead Letter Queue** | Filterable list of permanently failed tasks with full context |
| **Job Controls** | Pause / Resume / Cancel buttons directly from the detail view |



## Configuration

All settings in `application.properties` can be overridden via environment variables:

| Property | Env Var | Default | Description |
|----------|---------|---------|-------------|
| `mode` | `MODE` | `scheduler` | `scheduler` or `worker` |
| `db.url` | `DB_URL` | `jdbc:postgresql://localhost:5432/jobscheduler` | PostgreSQL JDBC URL |
| `db.user` | `DB_USER` | `postgres` | DB username |
| `db.password` | `DB_PASSWORD` | `postgres` | DB password |
| `zk.connect` | `ZK_CONNECT` | `localhost:2181` | ZooKeeper connection string |
| `scheduler.port` | `SCHEDULER_PORT` | `8080` | REST API port |
| `scheduler.tick.ms` | `SCHEDULER_TICK_MS` | `2000` | Scheduling loop interval |
| `heartbeat.timeout.seconds` | `HEARTBEAT_TIMEOUT_SECONDS` | `30` | Stale task threshold |
| `worker.id` | `WORKER_ID` | `worker-<pid>` | Unique worker identifier |
| `worker.port` | `WORKER_PORT` | `9090` | Worker HTTP server port |
| `worker.max.tasks` | `WORKER_MAX_TASKS` | `4` | Max concurrent tasks per worker |


