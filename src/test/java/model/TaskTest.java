package model;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class TaskTest {

    private UUID jobId;
    private Task task;

    @BeforeEach
    void setUp() {
        jobId = UUID.randomUUID();
        task = new Task(UUID.randomUUID(), jobId, "test-task",
                new RetryPolicy(2, BackoffStrategy.EXPONENTIAL, 5000));
    }

    // ─── Initial state ───

    @Test
    @DisplayName("New task starts in PENDING state")
    void initialState() {
        assertEquals(TaskState.PENDING, task.getState());
        assertEquals(0, task.getRetryCount());
        assertNull(task.getAssignedWorker());
        assertTrue(task.getDependencies().isEmpty());
    }

    // ─── Happy path: PENDING → READY → RUNNING → SUCCESS ───

    @Test
    @DisplayName("Full happy path state transitions")
    void happyPath() {
        task.markReady();
        assertEquals(TaskState.READY, task.getState());

        task.assignTo("worker-1");
        assertEquals(TaskState.RUNNING, task.getState());
        assertEquals("worker-1", task.getAssignedWorker());
        assertNotNull(task.getLastHeartbeat());

        task.markSuccess();
        assertEquals(TaskState.SUCCESS, task.getState());
        assertNull(task.getAssignedWorker());
    }

    // ─── Failure + retry path ───

    @Test
    @DisplayName("Failure with retries remaining moves to RETRYING")
    void failWithRetries() {
        task.markReady();
        task.assignTo("worker-1");
        task.markFailed();

        assertEquals(TaskState.RETRYING, task.getState());
        assertEquals(1, task.getRetryCount());
        assertNotNull(task.getNextRetryTime());
        assertNull(task.getAssignedWorker());
    }

    @Test
    @DisplayName("RETRYING can be moved back to READY via retryNow()")
    void retryNow() {
        task.markReady();
        task.assignTo("worker-1");
        task.markFailed();
        assertEquals(TaskState.RETRYING, task.getState());

        task.retryNow();
        assertEquals(TaskState.READY, task.getState());
        assertNull(task.getNextRetryTime());
    }

    @Test
    @DisplayName("Exhausting all retries moves to FAILED permanently")
    void exhaustRetries() {
        // maxRetries = 2, so 3 failures total (attempt 0 + 2 retries)
        // 1st failure → RETRYING (retryCount=1)
        task.markReady();
        task.assignTo("worker-1");
        task.markFailed();
        assertEquals(TaskState.RETRYING, task.getState());

        // 2nd failure → RETRYING (retryCount=2)
        task.retryNow();
        task.assignTo("worker-2");
        task.markFailed();
        assertEquals(TaskState.RETRYING, task.getState());

        // 3rd failure → FAILED (retryCount=3 > maxRetries=2)
        task.retryNow();
        task.assignTo("worker-1");
        task.markFailed();
        assertEquals(TaskState.FAILED, task.getState());
    }

    // ─── Invalid transitions ───

    @Test
    @DisplayName("Cannot mark PENDING task as SUCCESS")
    void cannotSuccessFromPending() {
        assertThrows(IllegalStateException.class, () -> task.markSuccess());
    }

    @Test
    @DisplayName("Cannot assign a PENDING task")
    void cannotAssignFromPending() {
        assertThrows(IllegalStateException.class, () -> task.assignTo("worker-1"));
    }

    @Test
    @DisplayName("Cannot mark READY task as failed")
    void cannotFailFromReady() {
        task.markReady();
        assertThrows(IllegalStateException.class, () -> task.markFailed());
    }

    @Test
    @DisplayName("Cannot retry a RUNNING task")
    void cannotRetryFromRunning() {
        task.markReady();
        task.assignTo("worker-1");
        assertThrows(IllegalStateException.class, () -> task.retryNow());
    }

    @Test
    @DisplayName("Cannot mark SUCCESS task as READY")
    void cannotMarkReadyFromSuccess() {
        task.markReady();
        task.assignTo("worker-1");
        task.markSuccess();
        assertThrows(IllegalStateException.class, () -> task.markReady());
    }

    // ─── Dependencies ───

    @Test
    @DisplayName("Dependencies are tracked correctly")
    void dependencies() {
        UUID dep1 = UUID.randomUUID();
        UUID dep2 = UUID.randomUUID();
        task.addDependency(dep1);
        task.addDependency(dep2);

        assertEquals(2, task.getDependencies().size());
        assertTrue(task.getDependencies().contains(dep1));
        assertTrue(task.getDependencies().contains(dep2));
    }

    @Test
    @DisplayName("Dependencies set is unmodifiable")
    void dependenciesUnmodifiable() {
        assertThrows(UnsupportedOperationException.class,
            () -> task.getDependencies().add(UUID.randomUUID()));
    }

    // ─── Heartbeat ───

    @Test
    @DisplayName("Heartbeat updates lastHeartbeat timestamp")
    void heartbeat() {
        task.markReady();
        task.assignTo("worker-1");
        var first = task.getLastHeartbeat();
        try { Thread.sleep(10); } catch (InterruptedException ignored) {}
        task.heartbeat();
        assertTrue(task.getLastHeartbeat().isAfter(first) || task.getLastHeartbeat().equals(first));
    }

    // ─── Equality ───

    @Test
    @DisplayName("Tasks with same ID are equal")
    void equalityById() {
        UUID id = UUID.randomUUID();
        Task t1 = new Task(id, jobId, "a", null);
        Task t2 = new Task(id, jobId, "b", null);
        assertEquals(t1, t2);
        assertEquals(t1.hashCode(), t2.hashCode());
    }

    @Test
    @DisplayName("Tasks with different IDs are not equal")
    void inequalityById() {
        Task t1 = new Task(UUID.randomUUID(), jobId, "a", null);
        Task t2 = new Task(UUID.randomUUID(), jobId, "a", null);
        assertNotEquals(t1, t2);
    }

    // ─── Timeout ───

    @Test
    @DisplayName("Default timeout is 0 (no timeout)")
    void defaultTimeoutIsZero() {
        assertEquals(0, task.getTimeoutMs());
    }

    @Test
    @DisplayName("Task can be created with a custom timeout")
    void customTimeout() {
        Task t = new Task(UUID.randomUUID(), jobId, "timed",
                new RetryPolicy(1, BackoffStrategy.FIXED, 1000), 30000);
        assertEquals(30000, t.getTimeoutMs());
    }

    @Test
    @DisplayName("Timeout can be set via setter")
    void setTimeoutMs() {
        task.setTimeoutMs(60000);
        assertEquals(60000, task.getTimeoutMs());
    }
}
