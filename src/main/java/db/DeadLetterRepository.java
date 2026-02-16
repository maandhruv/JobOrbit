package db;

import java.sql.*;
import java.time.Instant;
import java.util.*;
import java.util.logging.Logger;

/**
 * Repository for the Dead Letter Queue (DLQ).
 *
 * When a task permanently fails (retries exhausted or timed out with no
 * remaining retries), it is written here with full context so operators
 * can perform post-mortem analysis and optionally replay the task.
 */
public class DeadLetterRepository {

    private static final Logger LOG = Logger.getLogger(DeadLetterRepository.class.getName());
    private final DatabaseManager dbManager;

    public DeadLetterRepository(DatabaseManager dbManager) {
        this.dbManager = dbManager;
    }

    // ───────── Insert ─────────

    /**
     * Record a permanently failed task in the DLQ.
     *
     * @param taskId       the failed task
     * @param jobId        the owning job
     * @param taskName     human-readable task name
     * @param jobName      human-readable job name (may be null)
     * @param reason       e.g. "RETRIES_EXHAUSTED", "TIMEOUT"
     * @param retryCount   how many retries were attempted
     * @param maxRetries   the retry limit
     * @param backoff      backoff strategy name
     * @param timeoutMs    the task timeout (0 if none)
     * @param lastWorker   the last worker the task was assigned to
     * @param firstFailed  when the task first failed (may be null)
     */
    public void insertDeadLetter(UUID taskId, UUID jobId, String taskName,
                                 String jobName, String reason,
                                 int retryCount, int maxRetries,
                                 String backoff, long timeoutMs,
                                 String lastWorker, Instant firstFailed)
            throws SQLException {

        String sql = """
            INSERT INTO dead_letter_queue
                (dlq_id, task_id, job_id, task_name, job_name, failure_reason,
                 retry_count, max_retries, backoff, timeout_ms, last_worker, first_failed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, UUID.randomUUID());
            ps.setObject(2, taskId);
            ps.setObject(3, jobId);
            ps.setString(4, taskName);
            ps.setString(5, jobName);
            ps.setString(6, reason);
            ps.setInt(7, retryCount);
            ps.setInt(8, maxRetries);
            ps.setString(9, backoff);
            ps.setLong(10, timeoutMs);
            ps.setString(11, lastWorker);
            ps.setTimestamp(12, firstFailed != null
                    ? Timestamp.from(firstFailed) : null);
            ps.executeUpdate();
        }
        LOG.info("DLQ entry created for task " + taskId + " reason=" + reason);
    }

    // ───────── Queries ─────────

    /** Return all DLQ entries, most-recent first. */
    public List<Map<String, Object>> findAll() throws SQLException {
        String sql = "SELECT * FROM dead_letter_queue ORDER BY dead_at DESC";
        return query(sql, null);
    }

    /** Return DLQ entries for a specific job. */
    public List<Map<String, Object>> findByJob(UUID jobId) throws SQLException {
        String sql = "SELECT * FROM dead_letter_queue WHERE job_id = ? ORDER BY dead_at DESC";
        return query(sql, jobId);
    }

    /** Return a single DLQ entry by its DLQ ID. */
    public Optional<Map<String, Object>> findById(UUID dlqId) throws SQLException {
        String sql = "SELECT * FROM dead_letter_queue WHERE dlq_id = ?";
        List<Map<String, Object>> rows = query(sql, dlqId);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    /** Return total count of DLQ entries. */
    public int count() throws SQLException {
        String sql = "SELECT COUNT(*) FROM dead_letter_queue";
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getInt(1);
        }
    }

    // ───────── Helpers ─────────

    private List<Map<String, Object>> query(String sql, UUID param) throws SQLException {
        List<Map<String, Object>> list = new ArrayList<>();
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            if (param != null) ps.setObject(1, param);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    list.add(mapRow(rs));
                }
            }
        }
        return list;
    }

    private Map<String, Object> mapRow(ResultSet rs) throws SQLException {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("dlqId",         rs.getObject("dlq_id", UUID.class).toString());
        m.put("taskId",        rs.getObject("task_id", UUID.class).toString());
        m.put("jobId",         rs.getObject("job_id", UUID.class).toString());
        m.put("taskName",      rs.getString("task_name"));
        m.put("jobName",       rs.getString("job_name"));
        m.put("failureReason", rs.getString("failure_reason"));
        m.put("retryCount",    rs.getInt("retry_count"));
        m.put("maxRetries",    rs.getInt("max_retries"));
        m.put("backoff",       rs.getString("backoff"));
        m.put("timeoutMs",     rs.getLong("timeout_ms"));
        m.put("lastWorker",    rs.getString("last_worker"));

        Timestamp ff = rs.getTimestamp("first_failed_at");
        m.put("firstFailedAt", ff != null ? ff.toInstant().toString() : null);

        Timestamp da = rs.getTimestamp("dead_at");
        m.put("deadAt", da != null ? da.toInstant().toString() : null);

        return m;
    }
}
