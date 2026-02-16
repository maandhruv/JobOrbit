package model;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class JobTest {

    private Job job;

    @BeforeEach
    void setUp() {
        job = new Job(UUID.randomUUID(), "test-job", null);
    }

    // ─── Basics ───

    @Test
    @DisplayName("New job starts as SUBMITTED")
    void initialStatus() {
        assertEquals(JobStatus.SUBMITTED, job.getStatus());
        assertNotNull(job.getCreatedAt());
        assertFalse(job.isCron());
    }

    @Test
    @DisplayName("Job with cron schedule is detected")
    void cronJob() {
        Job cron = new Job(UUID.randomUUID(), "cron-job", "0 * * * *");
        assertTrue(cron.isCron());
        assertEquals("0 * * * *", cron.getCronSchedule());
    }

    // ─── Task management ───

    @Test
    @DisplayName("Tasks can be added and retrieved")
    void addAndRetrieveTasks() {
        Task t1 = createTask("task-1");
        Task t2 = createTask("task-2");
        job.addTask(t1);
        job.addTask(t2);

        assertEquals(2, job.getTasks().size());
        assertEquals(t1, job.getTask(t1.getTaskId()));
    }

    @Test
    @DisplayName("Root tasks have no dependencies")
    void rootTasks() {
        Task root = createTask("root");
        Task child = createTask("child");
        job.addTask(root);
        job.addTask(child);
        job.addDependency(child.getTaskId(), root.getTaskId());

        var roots = job.getRootTasks();
        assertEquals(1, roots.size());
        assertEquals(root, roots.get(0));
    }

    // ─── Dependencies ───

    @Test
    @DisplayName("Dependencies are tracked bidirectionally")
    void dependencyTracking() {
        Task parent = createTask("parent");
        Task child = createTask("child");
        job.addTask(parent);
        job.addTask(child);
        job.addDependency(child.getTaskId(), parent.getTaskId());

        assertTrue(job.getDependencies(child.getTaskId()).contains(parent.getTaskId()));
        assertTrue(job.getDependents(parent.getTaskId()).contains(child.getTaskId()));
    }

    @Test
    @DisplayName("Dependency with unknown task throws")
    void dependencyUnknownTask() {
        Task t = createTask("t");
        job.addTask(t);
        assertThrows(IllegalArgumentException.class,
            () -> job.addDependency(t.getTaskId(), UUID.randomUUID()));
    }

    // ─── Status recomputation ───

    @Test
    @DisplayName("All tasks SUCCESS → job SUCCESS")
    void allSuccessJobSuccess() {
        Task t1 = createTask("t1");
        Task t2 = createTask("t2");
        job.addTask(t1);
        job.addTask(t2);

        t1.markReady(); t1.assignTo("w"); t1.markSuccess();
        t2.markReady(); t2.assignTo("w"); t2.markSuccess();

        assertEquals(JobStatus.SUCCESS, job.recomputeStatus());
    }

    @Test
    @DisplayName("Any task FAILED → job FAILED")
    void anyFailedJobFailed() {
        Task t1 = createTask("t1");
        Task t2 = createTaskNoRetry("t2");
        job.addTask(t1);
        job.addTask(t2);

        t1.markReady(); t1.assignTo("w"); t1.markSuccess();
        t2.markReady(); t2.assignTo("w"); t2.markFailed();

        assertEquals(JobStatus.FAILED, job.recomputeStatus());
    }

    @Test
    @DisplayName("Mixed states → job RUNNING")
    void mixedStatesJobRunning() {
        Task t1 = createTask("t1");
        Task t2 = createTask("t2");
        job.addTask(t1);
        job.addTask(t2);

        t1.markReady(); t1.assignTo("w"); t1.markSuccess();
        // t2 still PENDING

        assertEquals(JobStatus.RUNNING, job.recomputeStatus());
    }

    // ─── Helpers ───

    private Task createTask(String name) {
        return new Task(UUID.randomUUID(), job.getJobId(), name,
                new RetryPolicy(2, BackoffStrategy.EXPONENTIAL, 5000));
    }

    private Task createTaskNoRetry(String name) {
        return new Task(UUID.randomUUID(), job.getJobId(), name,
                new RetryPolicy(0, BackoffStrategy.FIXED, 1000));
    }
}
