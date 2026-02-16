package scheduler;

import db.*;
import model.*;
import org.junit.jupiter.api.*;

import java.sql.*;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for task timeout detection and dead letter queue wiring.
 * Uses H2 in-memory DB via TestDatabaseHelper.
 */
class TimeoutAndDlqTest {

    private static TestDatabaseHelper dbHelper;
    private JobRepository jobRepo;
    private TaskRepository taskRepo;
    private DeadLetterRepository dlqRepo;
    private SchedulerService scheduler;

    @BeforeAll
    static void initH2() throws SQLException {
        dbHelper = new TestDatabaseHelper();
        dbHelper.initSchema();
    }

    @BeforeEach
    void setUp() throws SQLException {
        dbHelper.reset();
        DatabaseManager db = dbHelper.getDbManager();
        jobRepo  = new JobRepository(db);
        taskRepo = new TaskRepository(db);
        dlqRepo  = new DeadLetterRepository(db);
        scheduler = new SchedulerService(jobRepo, taskRepo, null, dlqRepo, 30, 1000);
    }

    // ─── Helpers ───

    private Task createTask(UUID jobId, String name, long timeoutMs) {
        return new Task(UUID.randomUUID(), jobId, name,
                new RetryPolicy(0, BackoffStrategy.FIXED, 1000), timeoutMs);
    }

    private Task createTaskWithRetries(UUID jobId, String name, int retries, long timeoutMs) {
        return new Task(UUID.randomUUID(), jobId, name,
                new RetryPolicy(retries, BackoffStrategy.FIXED, 1000), timeoutMs);
    }

    private UUID insertJob(String name) throws SQLException {
        UUID jobId = UUID.randomUUID();
        jobRepo.insertJob(new Job(jobId, name, null));
        jobRepo.updateJobStatus(jobId, JobStatus.RUNNING);
        return jobId;
    }

    // ─── Task Timeout Field Tests ───

    @Test
    @DisplayName("Task with timeoutMs is persisted and loaded correctly")
    void timeoutMsPersisted() throws SQLException {
        UUID jobId = insertJob("timeout-job");
        Task t = createTask(jobId, "timeout-task", 30000);
        taskRepo.insertTask(t);

        List<Task> tasks = taskRepo.findTasksByJob(jobId);
        assertEquals(1, tasks.size());
        assertEquals(30000, tasks.get(0).getTimeoutMs());
    }

    @Test
    @DisplayName("Task without timeoutMs defaults to 0")
    void defaultTimeoutMs() throws SQLException {
        UUID jobId = insertJob("no-timeout-job");
        Task t = new Task(UUID.randomUUID(), jobId, "no-timeout",
                new RetryPolicy(0, BackoffStrategy.FIXED, 1000));
        taskRepo.insertTask(t);

        List<Task> tasks = taskRepo.findTasksByJob(jobId);
        assertEquals(0, tasks.get(0).getTimeoutMs());
    }

    // ─── DLQ on Retry Exhaustion ───

    @Test
    @DisplayName("onTaskResult writes DLQ when retries are exhausted")
    void dlqOnRetriesExhausted() throws SQLException {
        UUID jobId = insertJob("dlq-job");
        Task t = createTask(jobId, "doomed-task", 0);  // 0 retries
        taskRepo.insertTask(t);

        // Move task to RUNNING
        taskRepo.bulkUpdateState(List.of(t.getTaskId()), TaskState.READY);
        taskRepo.assignTask(t.getTaskId(), "worker-1");

        // Report failure — should exhaust retries (maxRetries=0) and DLQ
        scheduler.onTaskResult(t.getTaskId(), jobId, false);

        // Verify DLQ entry
        assertEquals(1, dlqRepo.count());
        List<Map<String, Object>> entries = dlqRepo.findByJob(jobId);
        assertEquals(1, entries.size());
        assertEquals("doomed-task", entries.get(0).get("taskName"));
        assertEquals("RETRIES_EXHAUSTED", entries.get(0).get("failureReason"));
        assertEquals("dlq-job", entries.get(0).get("jobName"));
    }

    @Test
    @DisplayName("Failure with remaining retries does NOT write DLQ")
    void noDlqWhenRetriesRemain() throws SQLException {
        UUID jobId = insertJob("retry-job");
        Task t = createTaskWithRetries(jobId, "retryable-task", 3, 0);
        taskRepo.insertTask(t);

        taskRepo.bulkUpdateState(List.of(t.getTaskId()), TaskState.READY);
        taskRepo.assignTask(t.getTaskId(), "worker-1");

        scheduler.onTaskResult(t.getTaskId(), jobId, false);

        // Should NOT be in DLQ yet
        assertEquals(0, dlqRepo.count());

        // Task should be RETRYING
        List<Task> tasks = taskRepo.findTasksByJob(jobId);
        assertEquals(TaskState.RETRYING, tasks.get(0).getState());
    }

    @Test
    @DisplayName("Successful task result does NOT write DLQ")
    void noDlqOnSuccess() throws SQLException {
        UUID jobId = insertJob("success-job");
        Task t = createTask(jobId, "happy-task", 0);
        taskRepo.insertTask(t);

        taskRepo.bulkUpdateState(List.of(t.getTaskId()), TaskState.READY);
        taskRepo.assignTask(t.getTaskId(), "worker-1");

        scheduler.onTaskResult(t.getTaskId(), jobId, true);

        assertEquals(0, dlqRepo.count());
    }

    // ─── DLQ Context ───

    @Test
    @DisplayName("DLQ entry captures full context")
    void dlqCapturesContext() throws SQLException {
        UUID jobId = insertJob("context-job");
        Task t = new Task(UUID.randomUUID(), jobId, "context-task",
                new RetryPolicy(0, BackoffStrategy.EXPONENTIAL, 5000), 60000);
        taskRepo.insertTask(t);

        taskRepo.bulkUpdateState(List.of(t.getTaskId()), TaskState.READY);
        taskRepo.assignTask(t.getTaskId(), "worker-42");

        scheduler.onTaskResult(t.getTaskId(), jobId, false);

        List<Map<String, Object>> entries = dlqRepo.findAll();
        assertEquals(1, entries.size());
        Map<String, Object> e = entries.get(0);
        assertEquals(t.getTaskId().toString(), e.get("taskId"));
        assertEquals(jobId.toString(), e.get("jobId"));
        assertEquals("context-task", e.get("taskName"));
        assertEquals("context-job", e.get("jobName"));
        assertEquals("RETRIES_EXHAUSTED", e.get("failureReason"));
        assertEquals(1, e.get("retryCount"));  // 0 maxRetries, 1 attempt
        assertEquals(0, e.get("maxRetries"));
        assertEquals("EXPONENTIAL", e.get("backoff"));
        assertEquals(60000L, e.get("timeoutMs"));
    }

    // ─── Multiple DLQ entries ───

    @Test
    @DisplayName("Multiple failed tasks create multiple DLQ entries")
    void multipleDlqEntries() throws SQLException {
        UUID jobId = insertJob("multi-dlq-job");

        for (int i = 0; i < 3; i++) {
            Task t = createTask(jobId, "task-" + i, 0);
            taskRepo.insertTask(t);
            taskRepo.bulkUpdateState(List.of(t.getTaskId()), TaskState.READY);
            taskRepo.assignTask(t.getTaskId(), "worker-" + i);
            scheduler.onTaskResult(t.getTaskId(), jobId, false);
        }

        assertEquals(3, dlqRepo.count());
        assertEquals(3, dlqRepo.findByJob(jobId).size());
    }

    // ─── Scheduler without DLQ ───

    @Test
    @DisplayName("Scheduler without DLQ repo handles failures gracefully")
    void schedulerWithoutDlq() throws SQLException {
        SchedulerService noDlqScheduler = new SchedulerService(
                jobRepo, taskRepo, null, 30, 1000);

        UUID jobId = insertJob("no-dlq-job");
        Task t = createTask(jobId, "fail-task", 0);
        taskRepo.insertTask(t);
        taskRepo.bulkUpdateState(List.of(t.getTaskId()), TaskState.READY);
        taskRepo.assignTask(t.getTaskId(), "worker-1");

        // Should not throw even without DLQ repo
        assertDoesNotThrow(() -> noDlqScheduler.onTaskResult(t.getTaskId(), jobId, false));
        assertEquals(0, dlqRepo.count()); // no DLQ entry written
    }
}
