package db;

import model.*;

import java.sql.*;
import java.time.Instant;
import java.util.*;
import java.util.logging.Logger;

/**
 * Repository for Task CRUD.  Every state mutation goes through here
 * so that the DB always remains the source of truth.
 */
public class TaskRepository {

    private static final Logger LOG = Logger.getLogger(TaskRepository.class.getName());
    private final DatabaseManager dbManager;

    public TaskRepository(DatabaseManager dbManager) {
        this.dbManager = dbManager;
    }

    // ───────── Insert ─────────

    /** Persist a new task + its dependency edges inside a transaction. */
    public void insertTask(Task task) throws SQLException {
        try (Connection c = dbManager.getConnection()) {
            c.setAutoCommit(false);
            try {
                // insert task row
                String sql = "INSERT INTO tasks (task_id, job_id, name, state, retry_count, " +
                             "max_retries, backoff, initial_delay_ms, timeout_ms) VALUES (?,?,?,?,?,?,?,?,?)";
                try (PreparedStatement ps = c.prepareStatement(sql)) {
                    ps.setObject(1, task.getTaskId());
                    ps.setObject(2, task.getJobId());
                    ps.setString(3, task.getName());
                    ps.setString(4, task.getState().name());
                    ps.setInt(5, task.getRetryCount());
                    ps.setInt(6, task.getMaxRetries());
                    ps.setString(7, task.getRetryPolicy().getBackoff().name());
                    ps.setLong(8, task.getRetryPolicy().getInitialDelayMs());
                    ps.setLong(9, task.getTimeoutMs());
                    ps.executeUpdate();
                }
                // insert dependency edges
                if (!task.getDependencies().isEmpty()) {
                    String depSql = "INSERT INTO task_dependencies (task_id, depends_on_task_id) VALUES (?, ?)";
                    try (PreparedStatement ps = c.prepareStatement(depSql)) {
                        for (UUID dep : task.getDependencies()) {
                            ps.setObject(1, task.getTaskId());
                            ps.setObject(2, dep);
                            ps.addBatch();
                        }
                        ps.executeBatch();
                    }
                }
                c.commit();
            } catch (SQLException ex) {
                c.rollback();
                throw ex;
            }
        }
    }

    // ───────── State Updates ─────────

    /** Atomically assign a READY task to a worker → RUNNING. Uses SELECT ... FOR UPDATE. */
    public boolean assignTask(UUID taskId, String workerId) throws SQLException {
        try (Connection c = dbManager.getConnection()) {
            c.setAutoCommit(false);
            try {
                // lock the row
                String lock = "SELECT state FROM tasks WHERE task_id = ? FOR UPDATE";
                try (PreparedStatement ps = c.prepareStatement(lock)) {
                    ps.setObject(1, taskId);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (!rs.next()) { c.rollback(); return false; }
                        if (!TaskState.valueOf(rs.getString("state")).isAssignable()) {
                            c.rollback();
                            return false;
                        }
                    }
                }
                // update
                String upd = "UPDATE tasks SET state = 'RUNNING', assigned_worker = ?, " +
                             "last_heartbeat = NOW() WHERE task_id = ?";
                try (PreparedStatement ps = c.prepareStatement(upd)) {
                    ps.setString(1, workerId);
                    ps.setObject(2, taskId);
                    ps.executeUpdate();
                }
                c.commit();
                return true;
            } catch (SQLException ex) {
                c.rollback();
                throw ex;
            }
        }
    }

    /** Mark task as SUCCESS. */
    public void markSuccess(UUID taskId) throws SQLException {
        String sql = "UPDATE tasks SET state = 'SUCCESS', assigned_worker = NULL WHERE task_id = ?";
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, taskId);
            ps.executeUpdate();
        }
    }

    /** Mark task as FAILED or RETRYING depending on retry budget. */
    public TaskState markFailed(UUID taskId) throws SQLException {
        try (Connection c = dbManager.getConnection()) {
            c.setAutoCommit(false);
            try {
                // read current state
                String sel = "SELECT retry_count, max_retries, backoff, initial_delay_ms " +
                             "FROM tasks WHERE task_id = ? FOR UPDATE";
                int retryCount; int maxRetries; String backoff; long initDelay;
                try (PreparedStatement ps = c.prepareStatement(sel)) {
                    ps.setObject(1, taskId);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (!rs.next()) { c.rollback(); return null; }
                        retryCount = rs.getInt("retry_count");
                        maxRetries = rs.getInt("max_retries");
                        backoff = rs.getString("backoff");
                        initDelay = rs.getLong("initial_delay_ms");
                    }
                }

                int newRetryCount = retryCount + 1;
                TaskState newState;
                Timestamp nextRetry = null;
                if (newRetryCount <= maxRetries) {
                    newState = TaskState.RETRYING;
                    BackoffStrategy bs = BackoffStrategy.valueOf(backoff);
                    long delayMs = bs.computeDelay(newRetryCount, initDelay);
                    nextRetry = Timestamp.from(Instant.now().plusMillis(delayMs));
                } else {
                    newState = TaskState.FAILED;
                }

                String upd = "UPDATE tasks SET state = ?, retry_count = ?, assigned_worker = NULL, " +
                             "next_retry_time = ? WHERE task_id = ?";
                try (PreparedStatement ps = c.prepareStatement(upd)) {
                    ps.setString(1, newState.name());
                    ps.setInt(2, newRetryCount);
                    ps.setTimestamp(3, nextRetry);
                    ps.setObject(4, taskId);
                    ps.executeUpdate();
                }
                c.commit();
                return newState;
            } catch (SQLException ex) {
                c.rollback();
                throw ex;
            }
        }
    }

    /** Move RETRYING tasks whose retry time has elapsed back to READY. */
    public int promoteRetryingTasks() throws SQLException {
        String sql = "UPDATE tasks SET state = 'READY', next_retry_time = NULL " +
                     "WHERE state = 'RETRYING' AND next_retry_time <= NOW()";
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            return ps.executeUpdate();
        }
    }

    /** Heartbeat from worker. */
    public void recordHeartbeat(UUID taskId) throws SQLException {
        String sql = "UPDATE tasks SET last_heartbeat = NOW() WHERE task_id = ?";
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, taskId);
            ps.executeUpdate();
        }
    }

    // ───────── Job-level Bulk Operations ─────────

    /**
     * Cancel all non-terminal tasks for a job.
     * RUNNING tasks are stopped, PENDING/READY/RETRYING move to CANCELLED.
     * Returns the number of tasks cancelled.
     */
    public int cancelNonTerminalTasks(UUID jobId) throws SQLException {
        String sql = "UPDATE tasks SET state = 'CANCELLED', assigned_worker = NULL " +
                     "WHERE job_id = ? AND state NOT IN ('SUCCESS', 'FAILED', 'CANCELLED')";
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, jobId);
            return ps.executeUpdate();
        }
    }

    /**
     * Pause all active (non-terminal, non-running) tasks for a job.
     * RUNNING tasks are left alone (they finish naturally).
     * PENDING/READY/RETRYING → stored previous state and move to a "paused" holding state.
     * We store previous state in assigned_worker field (repurposed for paused tasks).
     */
    public int pauseActiveTasks(UUID jobId) throws SQLException {
        // Only pause tasks that haven't started running or finished
        String sql = "UPDATE tasks SET assigned_worker = state, state = 'CANCELLED' " +
                     "WHERE job_id = ? AND state IN ('PENDING', 'READY', 'RETRYING')";
        // Note: We use CANCELLED as the paused-task state in DB and the Job-level
        // PAUSED status distinguishes pause from cancel. On resume we restore.
        // Actually, let's be cleaner — we'll just mark non-running as PENDING on resume.
        // For pause: move READY → PENDING, RETRYING → PENDING. PENDING stays PENDING.
        String sqlReady = "UPDATE tasks SET state = 'PENDING' " +
                          "WHERE job_id = ? AND state IN ('READY', 'RETRYING')";
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sqlReady)) {
            ps.setObject(1, jobId);
            return ps.executeUpdate();
        }
    }

    /**
     * Resume tasks for a paused job: PENDING tasks whose deps are met
     * will be re-promoted by the normal scheduler tick.
     * This is a no-op — the scheduler's promotePendingTasks() handles it
     * once the job status flips back to RUNNING.
     */

    // ───────── Queries ─────────

    /** Look up the job_id for a given task. */
    public UUID findJobIdByTaskId(UUID taskId) throws SQLException {
        String sql = "SELECT job_id FROM tasks WHERE task_id = ?";
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) return rs.getObject("job_id", UUID.class);
                return null;
            }
        }
    }

    /** Load all tasks for a job, including dependencies. */
    public List<Task> findTasksByJob(UUID jobId) throws SQLException {
        Map<UUID, Task> taskMap = new LinkedHashMap<>();
        String sql = "SELECT * FROM tasks WHERE job_id = ?";
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, jobId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Task t = mapTask(rs);
                    taskMap.put(t.getTaskId(), t);
                }
            }
            // load dependencies
            if (!taskMap.isEmpty()) {
                String depSql = "SELECT task_id, depends_on_task_id FROM task_dependencies " +
                                "WHERE task_id = ANY(?)";
                try (PreparedStatement dp = c.prepareStatement(depSql)) {
                    UUID[] ids = taskMap.keySet().toArray(new UUID[0]);
                    dp.setArray(1, c.createArrayOf("uuid", ids));
                    try (ResultSet rs = dp.executeQuery()) {
                        while (rs.next()) {
                            UUID tid = rs.getObject("task_id", UUID.class);
                            UUID dep = rs.getObject("depends_on_task_id", UUID.class);
                            Task t = taskMap.get(tid);
                            if (t != null) t.addDependency(dep);
                        }
                    }
                }
            }
        }
        return new ArrayList<>(taskMap.values());
    }

    /** Find all READY tasks across all jobs (for the scheduler to assign). */
    public List<Task> findReadyTasks() throws SQLException {
        String sql = """
            SELECT t.* FROM tasks t
            JOIN jobs j ON j.job_id = t.job_id
            WHERE t.state = 'READY'
              AND j.status NOT IN ('PAUSED', 'CANCELLED')
            ORDER BY t.task_id
            """;
        List<Task> list = new ArrayList<>();
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                list.add(mapTask(rs));
            }
        }
        return list;
    }

    /** Find RUNNING tasks whose heartbeat is older than the given threshold. */
    public List<Task> findStaleTasks(int heartbeatTimeoutSeconds) throws SQLException {
        String sql = "SELECT * FROM tasks WHERE state = 'RUNNING' " +
                     "AND last_heartbeat < NOW() - INTERVAL '" + heartbeatTimeoutSeconds + " seconds'";
        List<Task> list = new ArrayList<>();
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                list.add(mapTask(rs));
            }
        }
        return list;
    }

    /**
     * Find RUNNING tasks whose timeout has been exceeded.
     * Only considers tasks with timeout_ms > 0 that have been running
     * longer than their timeout since their last heartbeat was set (assignment time).
     */
    public List<Task> findTimedOutTasks() throws SQLException {
        String sql = """
            SELECT * FROM tasks
            WHERE state = 'RUNNING'
              AND timeout_ms > 0
              AND last_heartbeat IS NOT NULL
              AND last_heartbeat < NOW() - (timeout_ms || ' milliseconds')::INTERVAL
            """;
        List<Task> list = new ArrayList<>();
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                list.add(mapTask(rs));
            }
        }
        return list;
    }

    /**
     * Find PENDING tasks whose all dependencies are SUCCESS.
     * These should transition to READY.
     */
    public List<Task> findPromotablePendingTasks() throws SQLException {
        // A PENDING task is promotable when every task it depends on is SUCCESS.
        String sql = """
            SELECT t.* FROM tasks t
            JOIN jobs j ON j.job_id = t.job_id
            WHERE t.state = 'PENDING'
              AND j.status NOT IN ('PAUSED', 'CANCELLED', 'SUCCESS', 'FAILED')
              AND NOT EXISTS (
                  SELECT 1 FROM task_dependencies d
                  JOIN tasks dep ON dep.task_id = d.depends_on_task_id
                  WHERE d.task_id = t.task_id
                    AND dep.state <> 'SUCCESS'
              )
            """;
        List<Task> list = new ArrayList<>();
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                list.add(mapTask(rs));
            }
        }
        return list;
    }

    /** Bulk-update state for a list of task IDs. */
    public void bulkUpdateState(List<UUID> taskIds, TaskState newState) throws SQLException {
        if (taskIds.isEmpty()) return;
        String sql = "UPDATE tasks SET state = ? WHERE task_id = ?";
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            for (UUID id : taskIds) {
                ps.setString(1, newState.name());
                ps.setObject(2, id);
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    // ───────── Helpers ─────────

    private Task mapTask(ResultSet rs) throws SQLException {
        UUID taskId = rs.getObject("task_id", UUID.class);
        UUID jobId  = rs.getObject("job_id", UUID.class);
        String name = rs.getString("name");
        int maxRetries = rs.getInt("max_retries");
        BackoffStrategy bs = BackoffStrategy.valueOf(rs.getString("backoff"));
        long initDelay = rs.getLong("initial_delay_ms");

        long timeoutMs = rs.getLong("timeout_ms");

        RetryPolicy rp = new RetryPolicy(maxRetries, bs, initDelay);
        Task t = new Task(taskId, jobId, name, rp, timeoutMs);
        t.setState(TaskState.valueOf(rs.getString("state")));
        t.setRetryCount(rs.getInt("retry_count"));
        t.setAssignedWorker(rs.getString("assigned_worker"));

        Timestamp hb = rs.getTimestamp("last_heartbeat");
        if (hb != null) t.setLastHeartbeat(hb.toInstant());

        Timestamp nrt = rs.getTimestamp("next_retry_time");
        if (nrt != null) t.setNextRetryTime(nrt.toInstant());

        return t;
    }
}
