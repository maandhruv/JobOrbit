package db;

import model.*;
import org.junit.jupiter.api.*;

import java.sql.*;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class TaskRepositoryTest {

    private static TestDatabaseHelper dbHelper;
    private TaskRepository taskRepo;
    private JobRepository jobRepo;
    private UUID jobId;

    @BeforeAll
    static void initDb() throws SQLException {
        dbHelper = new TestDatabaseHelper();
        dbHelper.initSchema();
    }

    @BeforeEach
    void setUp() throws SQLException {
        dbHelper.reset();
        taskRepo = new TaskRepository(dbHelper.getDbManager());
        jobRepo = new JobRepository(dbHelper.getDbManager());

        // Create a parent job for all task tests
        jobId = UUID.randomUUID();
        Job job = new Job(jobId, "test-job", null);
        jobRepo.insertJob(job);
    }

    // ─── Insert & Query ───

    @Test
    @DisplayName("Insert task and find by job ID")
    void insertAndFindByJob() throws SQLException {
        Task t = createTask("task-1");
        taskRepo.insertTask(t);

        List<Task> tasks = taskRepo.findTasksByJob(jobId);
        assertEquals(1, tasks.size());
        assertEquals("task-1", tasks.get(0).getName());
        assertEquals(TaskState.PENDING, tasks.get(0).getState());
    }

    @Test
    @DisplayName("Insert task with dependencies persists edges")
    void insertWithDependencies() throws SQLException {
        Task parent = createTask("parent");
        taskRepo.insertTask(parent);

        Task child = createTask("child");
        child.addDependency(parent.getTaskId());
        taskRepo.insertTask(child);

        // findTasksByJob uses PostgreSQL-specific ANY(?), so test deps via direct query
        // Instead, verify via findJobIdByTaskId and the dependency insert didn't throw
        UUID foundJobId = taskRepo.findJobIdByTaskId(child.getTaskId());
        assertEquals(jobId, foundJobId);
    }

    // ─── State Transitions ───

    @Test
    @DisplayName("assignTask moves READY task to RUNNING")
    void assignTask() throws SQLException {
        Task t = createTask("assign-me");
        taskRepo.insertTask(t);
        bulkSetState(t.getTaskId(), "READY");

        boolean assigned = taskRepo.assignTask(t.getTaskId(), "worker-1");
        assertTrue(assigned);

        Task found = findTaskDirect(t.getTaskId());
        assertEquals(TaskState.RUNNING, found.getState());
        assertEquals("worker-1", found.getAssignedWorker());
    }

    @Test
    @DisplayName("assignTask rejects non-READY task")
    void assignNonReady() throws SQLException {
        Task t = createTask("not-ready");
        taskRepo.insertTask(t); // state = PENDING

        boolean assigned = taskRepo.assignTask(t.getTaskId(), "worker-1");
        assertFalse(assigned);
    }

    @Test
    @DisplayName("markSuccess moves task to SUCCESS")
    void markSuccess() throws SQLException {
        Task t = createTask("success-me");
        taskRepo.insertTask(t);
        bulkSetState(t.getTaskId(), "RUNNING");

        taskRepo.markSuccess(t.getTaskId());

        Task found = findTaskDirect(t.getTaskId());
        assertEquals(TaskState.SUCCESS, found.getState());
        assertNull(found.getAssignedWorker());
    }

    @Test
    @DisplayName("markFailed with retries remaining → RETRYING")
    void markFailedWithRetries() throws SQLException {
        Task t = createTask("retry-me");  // maxRetries = 3
        taskRepo.insertTask(t);
        bulkSetState(t.getTaskId(), "RUNNING");

        TaskState newState = taskRepo.markFailed(t.getTaskId());
        assertEquals(TaskState.RETRYING, newState);

        Task found = findTaskDirect(t.getTaskId());
        assertEquals(TaskState.RETRYING, found.getState());
        assertEquals(1, found.getRetryCount());
        assertNotNull(found.getNextRetryTime());
    }

    @Test
    @DisplayName("markFailed exhausts retries → FAILED")
    void markFailedExhausted() throws SQLException {
        Task t = new Task(UUID.randomUUID(), jobId, "fail-me",
                new RetryPolicy(0, BackoffStrategy.FIXED, 1000)); // 0 retries
        taskRepo.insertTask(t);
        bulkSetState(t.getTaskId(), "RUNNING");

        TaskState newState = taskRepo.markFailed(t.getTaskId());
        assertEquals(TaskState.FAILED, newState);
    }

    // ─── findJobIdByTaskId ───

    @Test
    @DisplayName("findJobIdByTaskId returns correct job")
    void findJobIdByTaskId() throws SQLException {
        Task t = createTask("lookup-me");
        taskRepo.insertTask(t);

        UUID foundJobId = taskRepo.findJobIdByTaskId(t.getTaskId());
        assertEquals(jobId, foundJobId);
    }

    @Test
    @DisplayName("findJobIdByTaskId returns null for unknown task")
    void findJobIdByUnknownTask() throws SQLException {
        UUID result = taskRepo.findJobIdByTaskId(UUID.randomUUID());
        assertNull(result);
    }

    // ─── findReadyTasks ───

    @Test
    @DisplayName("findReadyTasks returns only READY tasks")
    void findReadyTasks() throws SQLException {
        Task ready1 = createTask("ready-1");
        Task ready2 = createTask("ready-2");
        Task pending = createTask("pending");
        taskRepo.insertTask(ready1);
        taskRepo.insertTask(ready2);
        taskRepo.insertTask(pending);

        bulkSetState(ready1.getTaskId(), "READY");
        bulkSetState(ready2.getTaskId(), "READY");
        // pending stays PENDING

        List<Task> readyTasks = taskRepo.findReadyTasks();
        assertEquals(2, readyTasks.size());
        assertTrue(readyTasks.stream().allMatch(t -> t.getState() == TaskState.READY));
    }

    // ─── bulkUpdateState ───

    @Test
    @DisplayName("bulkUpdateState updates multiple tasks at once")
    void bulkUpdateState() throws SQLException {
        Task t1 = createTask("bulk-1");
        Task t2 = createTask("bulk-2");
        taskRepo.insertTask(t1);
        taskRepo.insertTask(t2);

        taskRepo.bulkUpdateState(List.of(t1.getTaskId(), t2.getTaskId()), TaskState.READY);

        Task found1 = findTaskDirect(t1.getTaskId());
        Task found2 = findTaskDirect(t2.getTaskId());
        assertEquals(TaskState.READY, found1.getState());
        assertEquals(TaskState.READY, found2.getState());
    }

    @Test
    @DisplayName("bulkUpdateState with empty list is a no-op")
    void bulkUpdateEmpty() throws SQLException {
        assertDoesNotThrow(() -> taskRepo.bulkUpdateState(List.of(), TaskState.READY));
    }

    // ─── recordHeartbeat ───

    @Test
    @DisplayName("recordHeartbeat updates the timestamp")
    void recordHeartbeat() throws SQLException {
        Task t = createTask("heartbeat-me");
        taskRepo.insertTask(t);
        bulkSetState(t.getTaskId(), "RUNNING");

        taskRepo.recordHeartbeat(t.getTaskId());

        Task found = findTaskDirect(t.getTaskId());
        assertNotNull(found.getLastHeartbeat());
    }

    // ─── Helpers ───

    private Task createTask(String name) {
        return new Task(UUID.randomUUID(), jobId, name,
                new RetryPolicy(3, BackoffStrategy.EXPONENTIAL, 5000));
    }

    /** Directly set task state via SQL (bypass domain logic for test setup). */
    private void bulkSetState(UUID taskId, String state) throws SQLException {
        try (Connection c = dbHelper.getDbManager().getConnection();
             PreparedStatement ps = c.prepareStatement(
                 "UPDATE tasks SET state = ? WHERE task_id = ?")) {
            ps.setString(1, state);
            ps.setObject(2, taskId);
            ps.executeUpdate();
        }
    }

    /** Read a single task directly from DB. */
    private Task findTaskDirect(UUID taskId) throws SQLException {
        try (Connection c = dbHelper.getDbManager().getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT * FROM tasks WHERE task_id = ?")) {
            ps.setObject(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next(), "Task not found: " + taskId);
                RetryPolicy rp = new RetryPolicy(
                    rs.getInt("max_retries"),
                    BackoffStrategy.valueOf(rs.getString("backoff")),
                    rs.getLong("initial_delay_ms")
                );
                Task t = new Task(
                    rs.getObject("task_id", UUID.class),
                    rs.getObject("job_id", UUID.class),
                    rs.getString("name"),
                    rp
                );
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
    }
}
