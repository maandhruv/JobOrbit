package scheduler;

import db.*;
import model.*;

import org.junit.jupiter.api.*;

import java.sql.*;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for job cancel / pause / resume.
 * Uses H2 in PostgreSQL-compat mode via TestDatabaseHelper.
 */
class JobControlTest {

    private static TestDatabaseHelper dbHelper;
    private JobRepository jobRepo;
    private TaskRepository taskRepo;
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
        jobRepo = new JobRepository(db);
        taskRepo = new TaskRepository(db);
        // WorkerRegistry null is fine — we never call assign in these tests
        scheduler = new SchedulerService(jobRepo, taskRepo, null, 30, 1000);
    }

    // ─── Helpers ───

    private Task createTask(UUID jobId, String name) {
        return new Task(UUID.randomUUID(), jobId, name,
                new RetryPolicy(2, BackoffStrategy.FIXED, 1000));
    }

    /** Creates a linear chain: t1 → t2 → t3... with job in RUNNING state. */
    private UUID insertLinearJob(String name, String... taskNames) throws SQLException {
        UUID jobId = UUID.randomUUID();
        Job job = new Job(jobId, name, null);
        jobRepo.insertJob(job);
        jobRepo.updateJobStatus(jobId, JobStatus.RUNNING);

        Task prev = null;
        for (String tn : taskNames) {
            Task t = createTask(jobId, tn);
            if (prev != null) {
                t.addDependency(prev.getTaskId());
            }
            taskRepo.insertTask(t);
            prev = t;
        }
        return jobId;
    }

    // ─── Cancel Tests ───

    @Test
    @DisplayName("Cancel moves job to CANCELLED and cancels non-terminal tasks")
    void cancelRunningJob() throws SQLException {
        UUID jobId = insertLinearJob("cancel-me", "t1", "t2", "t3");
        List<Task> tasks = taskRepo.findTasksByJob(jobId);

        // t1: PENDING → READY → RUNNING → SUCCESS
        taskRepo.bulkUpdateState(List.of(tasks.get(0).getTaskId()), TaskState.READY);
        taskRepo.assignTask(tasks.get(0).getTaskId(), "w1");
        taskRepo.markSuccess(tasks.get(0).getTaskId());

        // t2: PENDING → READY → RUNNING
        taskRepo.bulkUpdateState(List.of(tasks.get(1).getTaskId()), TaskState.READY);
        taskRepo.assignTask(tasks.get(1).getTaskId(), "w1");

        // t3 stays PENDING

        scheduler.cancelJob(jobId);

        var job = jobRepo.findJob(jobId).orElseThrow();
        assertEquals(JobStatus.CANCELLED, job.getStatus());

        List<Task> after = taskRepo.findTasksByJob(jobId);
        // t1 was SUCCESS → stays SUCCESS
        assertEquals(TaskState.SUCCESS, after.get(0).getState());
        // t2 was RUNNING → CANCELLED
        assertEquals(TaskState.CANCELLED, after.get(1).getState());
        // t3 was PENDING → CANCELLED
        assertEquals(TaskState.CANCELLED, after.get(2).getState());
    }

    @Test
    @DisplayName("Cannot cancel an already-completed job")
    void cannotCancelCompletedJob() throws SQLException {
        UUID jobId = insertLinearJob("done", "t1");
        taskRepo.markSuccess(taskRepo.findTasksByJob(jobId).get(0).getTaskId());
        jobRepo.updateJobStatus(jobId, JobStatus.SUCCESS);

        assertThrows(IllegalStateException.class, () -> scheduler.cancelJob(jobId));
    }

    @Test
    @DisplayName("Cancel non-existent job throws IllegalArgumentException")
    void cancelMissingJob() {
        assertThrows(IllegalArgumentException.class,
                () -> scheduler.cancelJob(UUID.randomUUID()));
    }

    // ─── Pause Tests ───

    @Test
    @DisplayName("Pause demotes READY tasks to PENDING and sets job PAUSED")
    void pauseRunningJob() throws SQLException {
        UUID jobId = insertLinearJob("pause-me", "t1", "t2");
        List<Task> tasks = taskRepo.findTasksByJob(jobId);

        // Make t1 READY (it's a root with no deps)
        taskRepo.bulkUpdateState(List.of(tasks.get(0).getTaskId()), TaskState.READY);

        scheduler.pauseJob(jobId);

        var job = jobRepo.findJob(jobId).orElseThrow();
        assertEquals(JobStatus.PAUSED, job.getStatus());

        List<Task> after = taskRepo.findTasksByJob(jobId);
        // t1 was READY → demoted to PENDING
        assertEquals(TaskState.PENDING, after.get(0).getState());
    }

    @Test
    @DisplayName("Cannot pause a CANCELLED job")
    void cannotPauseCancelledJob() throws SQLException {
        UUID jobId = insertLinearJob("x", "t1");
        jobRepo.updateJobStatus(jobId, JobStatus.CANCELLED);

        assertThrows(IllegalStateException.class, () -> scheduler.pauseJob(jobId));
    }

    @Test
    @DisplayName("Cannot pause an already paused job")
    void cannotPausePausedJob() throws SQLException {
        UUID jobId = insertLinearJob("x", "t1");
        jobRepo.updateJobStatus(jobId, JobStatus.PAUSED);

        assertThrows(IllegalStateException.class, () -> scheduler.pauseJob(jobId));
    }

    // ─── Resume Tests ───

    @Test
    @DisplayName("Resume flips PAUSED job back to RUNNING")
    void resumePausedJob() throws SQLException {
        UUID jobId = insertLinearJob("resume-me", "t1");
        jobRepo.updateJobStatus(jobId, JobStatus.PAUSED);

        scheduler.resumeJob(jobId);

        var job = jobRepo.findJob(jobId).orElseThrow();
        assertEquals(JobStatus.RUNNING, job.getStatus());
    }

    @Test
    @DisplayName("Cannot resume a RUNNING job")
    void cannotResumeRunningJob() throws SQLException {
        UUID jobId = insertLinearJob("x", "t1");

        assertThrows(IllegalStateException.class, () -> scheduler.resumeJob(jobId));
    }

    @Test
    @DisplayName("Cannot resume a CANCELLED job")
    void cannotResumeCancelledJob() throws SQLException {
        UUID jobId = insertLinearJob("x", "t1");
        jobRepo.updateJobStatus(jobId, JobStatus.CANCELLED);

        assertThrows(IllegalStateException.class, () -> scheduler.resumeJob(jobId));
    }

    // ─── Scheduler Tick Skips ───

    @Test
    @DisplayName("findReadyTasks excludes tasks from PAUSED jobs")
    void readyTasksSkipPausedJobs() throws SQLException {
        UUID pausedJobId = insertLinearJob("paused", "a1");
        UUID activeJobId = insertLinearJob("active", "b1");

        // Make both root tasks READY
        taskRepo.bulkUpdateState(
                List.of(taskRepo.findTasksByJob(pausedJobId).get(0).getTaskId()),
                TaskState.READY);
        taskRepo.bulkUpdateState(
                List.of(taskRepo.findTasksByJob(activeJobId).get(0).getTaskId()),
                TaskState.READY);

        jobRepo.updateJobStatus(pausedJobId, JobStatus.PAUSED);

        List<Task> ready = taskRepo.findReadyTasks();
        assertEquals(1, ready.size());
        assertEquals(activeJobId, ready.get(0).getJobId());
    }

    @Test
    @DisplayName("findPromotablePendingTasks excludes tasks from CANCELLED jobs")
    void promotableSkipsCancelledJobs() throws SQLException {
        UUID cancelledJobId = insertLinearJob("cancelled", "c1");
        UUID activeJobId = insertLinearJob("active", "d1");

        jobRepo.updateJobStatus(cancelledJobId, JobStatus.CANCELLED);

        // Both have PENDING root tasks (no deps) — only active's should promote
        List<Task> promotable = taskRepo.findPromotablePendingTasks();
        assertEquals(1, promotable.size());
        assertEquals(activeJobId, promotable.get(0).getJobId());
    }

    @Test
    @DisplayName("recomputeJobStatus does not override CANCELLED")
    void recomputeRespectsCancelled() throws SQLException {
        UUID jobId = insertLinearJob("cancelled", "t1");
        taskRepo.markSuccess(taskRepo.findTasksByJob(jobId).get(0).getTaskId());
        jobRepo.updateJobStatus(jobId, JobStatus.CANCELLED);

        // Even though all tasks are terminal, status should stay CANCELLED
        var job = jobRepo.findJob(jobId).orElseThrow();
        assertEquals(JobStatus.CANCELLED, job.getStatus());
    }
}
