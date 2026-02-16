# Distributed Job Scheduler

A production-grade distributed job scheduler built in Java from scratch. Supports DAG-based task workflows, leader-elected scheduling, worker pool execution, retry with exponential backoff, per-task timeouts, dead letter queue, built-in web dashboard, and full fault tolerance.

## Architecture

```
┌─────────────┐
│ REST Client │
└──────┬──────┘
       │
       ▼
┌──────────────────────┐
│  Scheduler Service   │     ←── ZooKeeper leader election
│  (Leader elected)    │         (ephemeral znodes)
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│  Metadata Store      │     ←── Source of truth
│  (PostgreSQL)        │         Jobs, Tasks, DAG edges
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│  Worker Pool         │     ←── N nodes
│  Execute + Heartbeat │         Dumb executors
└──────────────────────┘
```

## Components

### Models
| Class | Description |
|-------|-------------|
| `Job` | Logical workflow with optional cron schedule, owns a DAG of tasks |
| `Task` | Smallest executable unit — idempotent, can depend on other tasks, optional timeout |
| `TaskState` | `PENDING → READY → RUNNING → SUCCESS / FAILED / RETRYING / CANCELLED` |
| `RetryPolicy` | Configurable max retries + backoff strategy (fixed/linear/exponential) |

### Dead Letter Queue
When a task permanently fails (retries exhausted or timed out), it is logged to the `dead_letter_queue`
table with full context: task/job names, retry count, backoff strategy, timeout, last worker,
and timestamps. Query via `GET /api/dlq`.

### Scheduler (The Brain)
- Parses job definitions & validates DAG (cycle detection via Kahn's algorithm)
- Resolves dependencies: `PENDING → READY` when all deps are `SUCCESS`
- Assigns `READY` tasks to workers (round-robin)
- Handles retries: `RETRYING → READY` after backoff delay
- Detects stale tasks via heartbeat monitoring
- Enforces per-task timeouts — marks timed-out tasks as failed, triggers retry/DLQ
- Supports job cancel, pause, and resume

### Leader Election (ZooKeeper)
- Ephemeral sequential znodes under `/election`
- Lowest sequence number = leader
- Watches predecessor only (prevents herd effect)
- Automatic failover on leader crash

### Worker Nodes
- Register with scheduler via REST
- Execute assigned tasks
- Send heartbeats every 10s
- Report success/failure back to scheduler

### Fault Tolerance
| Failure | Recovery |
|---------|----------|
| **Worker crash** | Heartbeat lost → task moved to `READY` → reassigned |
| **Scheduler crash** | ZK leader znode disappears → new leader elected → state recovered from DB |
| **Partial execution** | At-least-once semantics (tasks must be idempotent) |

## Task State Machine

```
PENDING
  │  deps satisfied
  ▼
READY
  │  assigned to worker
  ▼
RUNNING
  ├── success ──────────► SUCCESS
  ├── fail + retries ───► RETRYING ──► READY
  └── fail + no retries ► FAILED
```

## Database Schema

```sql
jobs (job_id UUID PK, name, schedule, status, created_at)
tasks (task_id UUID PK, job_id FK, name, state, retry_count, max_retries,
       backoff, initial_delay_ms, assigned_worker, last_heartbeat, next_retry_time)
task_dependencies (task_id, depends_on_task_id)  -- DAG edges
workers (worker_id PK, host, port, status, last_heartbeat, registered_at)
```

## 🐳 Docker Deployment (Recommended)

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

### Screenshot Tour
1. **Jobs tab** — Lists all jobs with `SUBMITTED` / `RUNNING` / `SUCCESS` / `FAILED` / `PAUSED` / `CANCELLED` badges and a progress bar
2. **Click a job** — Task DAG drawn as a left-to-right topological graph (green = success, blue = running, red = failed, yellow = retrying)
3. **Submit tab** — Add tasks with a form builder (name, deps, retries, backoff, timeout) or paste JSON directly
4. **Workers tab** — Live worker grid with active/inactive dots and heartbeat timestamps
5. **DLQ tab** — Red-bordered cards showing failure reason, retry count, backoff, and timestamps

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

## Project Structure

```
├── build.gradle                          # Gradle build config + dependencies
├── settings.gradle                       # Project name
├── Dockerfile                            # Multi-stage build (JDK 17 → JRE 17)
├── .dockerignore                         # Docker build exclusions
├── docker-compose.yml                    # Full stack: Postgres + ZK + Scheduler + Workers
├── src/
│   ├── main/
│   │   ├── java/
│   │   │   ├── App.java                  # Entry point (scheduler or worker mode)
│   │   │   ├── api/
│   │   │   │   ├── RateLimiter.java      # Token-bucket rate limiting (per-IP + global)
│   │   │   │   └── RestApiServer.java    # REST API endpoints + rate limiting
│   │   │   ├── config/
│   │   │   │   └── AppConfig.java        # Configuration management
│   │   │   ├── db/
│   │   │   │   ├── DatabaseManager.java      # Connection management + schema init
│   │   │   │   ├── DeadLetterRepository.java  # Dead letter queue CRUD
│   │   │   │   ├── JobRepository.java         # Job CRUD
│   │   │   │   └── TaskRepository.java        # Task CRUD + state machine
│   │   │   ├── election/
│   │   │   │   └── LeaderElection.java   # ZooKeeper leader election
│   │   │   ├── model/
│   │   │   │   ├── BackoffStrategy.java  # FIXED / LINEAR / EXPONENTIAL
│   │   │   │   ├── Job.java              # Job entity
│   │   │   │   ├── JobStatus.java        # SUBMITTED / RUNNING / SUCCESS / FAILED / PAUSED / CANCELLED
│   │   │   │   ├── RetryPolicy.java      # Retry configuration
│   │   │   │   ├── Task.java             # Task entity + state transitions + timeout
│   │   │   │   └── TaskState.java        # 7-state lifecycle enum
│   │   │   ├── scheduler/
│   │   │   │   ├── CronParser.java       # 5-field cron expression parser
│   │   │   │   ├── DAGValidator.java     # Cycle detection (Kahn's algorithm)
│   │   │   │   ├── SchedulerService.java # The brain — scheduling loop
│   │   │   │   └── WorkerRegistry.java   # Worker tracking + notification
│   │   │   └── worker/
│   │   │       ├── WorkerNode.java       # Task executor + heartbeat
│   │   │       └── WorkerServer.java     # Worker HTTP server
│   │   └── resources/
│   │       ├── application.properties    # Default configuration
│   │       └── static/
│   │           └── index.html            # Dashboard UI (HTML + CSS + JS)
│   └── test/
│       └── java/
│           ├── api/
│           │   └── RateLimiterTest.java       # Rate limiter unit tests (25 tests)
│           ├── db/
│           │   ├── DeadLetterRepositoryTest.java  # DLQ integration tests
│           │   ├── JobRepositoryTest.java         # Job CRUD integration tests (H2)
│           │   ├── TaskRepositoryTest.java        # Task state machine integration tests
│           │   └── TestDatabaseHelper.java        # H2 in-memory DB test helper
│           ├── model/
│           │   ├── BackoffStrategyTest.java   # Backoff computation tests
│           │   ├── JobTest.java               # Job model + status recomputation
│           │   ├── RetryPolicyTest.java       # Retry policy validation
│           │   ├── TaskStateTest.java         # State enum properties
│           │   └── TaskTest.java              # State machine transitions + timeout
│           └── scheduler/
│               ├── CronParserTest.java        # Cron expression parsing + matching
│               ├── DAGValidatorTest.java      # Cycle detection edge cases
│               ├── JobControlTest.java        # Cancel / pause / resume tests
│               └── TimeoutAndDlqTest.java     # Timeout detection + DLQ wiring
```

## Key Design Decisions

1. **DB as source of truth** — If the DB is correct, the system survives anything
2. **SELECT ... FOR UPDATE** — Prevents two schedulers from assigning the same task
3. **Idempotent tasks** — At-least-once execution requires tasks to be idempotent
4. **Ephemeral znodes** — ZooKeeper automatically detects dead schedulers
5. **Predecessor-only watch** — Prevents herd effect during leader election
6. **Deterministic state machine** — Scheduler is a pure function of DB state
