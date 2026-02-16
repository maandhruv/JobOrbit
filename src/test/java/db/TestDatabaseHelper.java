package db;

import java.sql.*;

/**
 * Test helper: manages an H2 in-memory database that mirrors the
 * PostgreSQL schema closely enough for integration tests.
 *
 * H2 runs in PostgreSQL compatibility mode so UUID, TEXT, NOW() etc. work.
 */
public class TestDatabaseHelper {

    private static final String JDBC_URL = "jdbc:h2:mem:testdb;MODE=PostgreSQL;DB_CLOSE_DELAY=-1";
    private static final String USER = "sa";
    private static final String PASSWORD = "";

    private final DatabaseManager dbManager;

    public TestDatabaseHelper() {
        this.dbManager = new DatabaseManager(JDBC_URL, USER, PASSWORD);
    }

    public DatabaseManager getDbManager() {
        return dbManager;
    }

    /** Create all tables (H2-compatible DDL). */
    public void initSchema() throws SQLException {
        String ddl = """
            CREATE TABLE IF NOT EXISTS jobs (
                job_id      UUID PRIMARY KEY,
                name        TEXT NOT NULL,
                schedule    TEXT,
                status      TEXT NOT NULL DEFAULT 'SUBMITTED',
                created_at  TIMESTAMP NOT NULL DEFAULT NOW()
            );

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

            CREATE TABLE IF NOT EXISTS task_dependencies (
                task_id            UUID NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
                depends_on_task_id UUID NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
                PRIMARY KEY (task_id, depends_on_task_id)
            );

            CREATE TABLE IF NOT EXISTS workers (
                worker_id       TEXT PRIMARY KEY,
                host            TEXT NOT NULL,
                port            INT NOT NULL,
                status          TEXT NOT NULL DEFAULT 'ACTIVE',
                last_heartbeat  TIMESTAMP NOT NULL DEFAULT NOW(),
                registered_at   TIMESTAMP NOT NULL DEFAULT NOW()
            );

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
            """;

        try (Connection conn = dbManager.getConnection();
             Statement stmt = conn.createStatement()) {
            stmt.execute(ddl);
        }
    }

    /** Drop all tables (clean slate between tests). */
    public void dropAll() throws SQLException {
        try (Connection conn = dbManager.getConnection();
             Statement stmt = conn.createStatement()) {
            stmt.execute("DROP TABLE IF EXISTS dead_letter_queue");
            stmt.execute("DROP TABLE IF EXISTS task_dependencies");
            stmt.execute("DROP TABLE IF EXISTS tasks");
            stmt.execute("DROP TABLE IF EXISTS jobs");
            stmt.execute("DROP TABLE IF EXISTS workers");
        }
    }

    /** Nuke and recreate. */
    public void reset() throws SQLException {
        dropAll();
        initSchema();
    }
}
