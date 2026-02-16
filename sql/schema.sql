-- ═══════════════════════════════════════════════════════════
--  Distributed Job Scheduler — Database Schema (PostgreSQL)
-- ═══════════════════════════════════════════════════════════
--  This is the source of truth.  If the DB is correct the
--  system survives any crash.
-- ═══════════════════════════════════════════════════════════

-- Jobs table
CREATE TABLE IF NOT EXISTS jobs (
    job_id      UUID PRIMARY KEY,
    name        TEXT NOT NULL,
    schedule    TEXT,                          -- cron expression (NULL = manual)
    status      TEXT NOT NULL DEFAULT 'SUBMITTED',
    created_at  TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Tasks table (MOST IMPORTANT)
CREATE TABLE IF NOT EXISTS tasks (
    task_id          UUID PRIMARY KEY,
    job_id           UUID NOT NULL REFERENCES jobs(job_id) ON DELETE CASCADE,
    name             TEXT NOT NULL,
    state            TEXT NOT NULL DEFAULT 'PENDING',
    retry_count      INT NOT NULL DEFAULT 0,
    max_retries      INT NOT NULL DEFAULT 3,
    backoff          TEXT NOT NULL DEFAULT 'EXPONENTIAL',
    initial_delay_ms BIGINT NOT NULL DEFAULT 10000,
    timeout_ms       BIGINT NOT NULL DEFAULT 0,
    assigned_worker  TEXT,
    last_heartbeat   TIMESTAMP,
    next_retry_time  TIMESTAMP
);

-- DAG edges  (task_id depends on depends_on_task_id)
CREATE TABLE IF NOT EXISTS task_dependencies (
    task_id            UUID NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
    depends_on_task_id UUID NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
    PRIMARY KEY (task_id, depends_on_task_id)
);

-- Worker registry
CREATE TABLE IF NOT EXISTS workers (
    worker_id       TEXT PRIMARY KEY,
    host            TEXT NOT NULL,
    port            INT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'ACTIVE',
    last_heartbeat  TIMESTAMP NOT NULL DEFAULT NOW(),
    registered_at   TIMESTAMP NOT NULL DEFAULT NOW()
);

-- ─── Indexes for hot queries ────────────────────────────
CREATE INDEX IF NOT EXISTS idx_tasks_state      ON tasks(state);
CREATE INDEX IF NOT EXISTS idx_tasks_job_id     ON tasks(job_id);
CREATE INDEX IF NOT EXISTS idx_tasks_worker     ON tasks(assigned_worker);
CREATE INDEX IF NOT EXISTS idx_tasks_heartbeat  ON tasks(last_heartbeat);
CREATE INDEX IF NOT EXISTS idx_tasks_retry_time ON tasks(next_retry_time);

-- Dead letter queue for permanently failed tasks
CREATE TABLE IF NOT EXISTS dead_letter_queue (
    dlq_id          UUID PRIMARY KEY,
    task_id         UUID NOT NULL,
    job_id          UUID NOT NULL,
    task_name       TEXT NOT NULL,
    job_name        TEXT,
    failure_reason  TEXT NOT NULL DEFAULT 'RETRIES_EXHAUSTED',
    retry_count     INT NOT NULL,
    max_retries     INT NOT NULL,
    backoff         TEXT NOT NULL,
    timeout_ms      BIGINT NOT NULL DEFAULT 0,
    last_worker     TEXT,
    first_failed_at TIMESTAMP,
    dead_at         TIMESTAMP NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_dlq_job_id  ON dead_letter_queue(job_id);
CREATE INDEX IF NOT EXISTS idx_dlq_dead_at ON dead_letter_queue(dead_at);

-- ─── Valid enum values (for documentation) ──────────────
-- JobStatus:  SUBMITTED | RUNNING | SUCCESS | FAILED | PAUSED | CANCELLED
-- TaskState:  PENDING | READY | RUNNING | SUCCESS | FAILED | RETRYING | CANCELLED
-- Backoff:    FIXED | LINEAR | EXPONENTIAL
-- Worker:     ACTIVE | INACTIVE
