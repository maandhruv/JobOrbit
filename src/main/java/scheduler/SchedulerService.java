package scheduler;

import db.*;
import model.*;

import java.sql.SQLException;
import java.util.*;
import java.util.concurrent.*;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * The Scheduler — "The Brain" of the system.
 *
 * Responsibilities:
 *  1. Accept new job definitions, validate their DAG, persist them.
 *  2. Continuously resolve DAG dependencies (PENDING → READY).
 *  3. Assign READY tasks to available workers.
 *  4. Promote RETRYING tasks whose delay has elapsed back to READY.
 *  5. Detect stale RUNNING tasks (heartbeat lost) and re-queue them.
 *  6. Recompute job status after task completion.
 *
 * Runs in a loop only when THIS node is the elected leader.
 */
public class SchedulerService {

    private static final Logger LOG = Logger.getLogger(SchedulerService.class.getName());

    private final JobRepository jobRepo;
    private final TaskRepository taskRepo;
    private final WorkerRegistry workerRegistry;
    private final DeadLetterRepository dlqRepo;

    private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(4);
    private volatile boolean running = false;

    /** Persistent round-robin counter so worker assignment rotates across ticks. */
    private int roundRobinIndex = 0;

    /* configurable knobs */
    private final int heartbeatTimeoutSeconds;
    private final int schedulerTickMs;

    public SchedulerService(JobRepository jobRepo,
                            TaskRepository taskRepo,
                            WorkerRegistry workerRegistry,
                            int heartbeatTimeoutSeconds,
                            int schedulerTickMs) {
        this(jobRepo, taskRepo, workerRegistry, null, heartbeatTimeoutSeconds, schedulerTickMs);
    }

    public SchedulerService(JobRepository jobRepo,
                            TaskRepository taskRepo,
                            WorkerRegistry workerRegistry,
                            DeadLetterRepository dlqRepo,
                            int heartbeatTimeoutSeconds,
                            int schedulerTickMs) {
        this.jobRepo = jobRepo;
        this.taskRepo = taskRepo;
        this.workerRegistry = workerRegistry;
        this.dlqRepo = dlqRepo;
        this.heartbeatTimeoutSeconds = heartbeatTimeoutSeconds;
        this.schedulerTickMs = schedulerTickMs;
    }

    // ───────── Job Submission ─────────

    /**
     * Submit a new job.  Validates the DAG (rejects cycles), persists
     * the job + tasks + edges, marks root tasks as READY.
     */
    public Job submitJob(Job job) throws SQLException {
        // 1. Cycle detection
        DAGValidator.validateOrThrow(job.getTasks());

        // 2. Persist job
        jobRepo.insertJob(job);

        // 3. Persist tasks
        for (Task t : job.getTasks()) {
            taskRepo.insertTask(t);
        }

        // 4. Root tasks (no dependencies) → READY immediately
        List<UUID> rootIds = new ArrayList<>();
        for (Task t : job.getRootTasks()) {
            rootIds.add(t.getTaskId());
            t.markReady();
        }
        taskRepo.bulkUpdateState(rootIds, TaskState.READY);

        // 5. Job → RUNNING
        job.setStatus(JobStatus.RUNNING);
        jobRepo.updateJobStatus(job.getJobId(), JobStatus.RUNNING);

        LOG.info("Submitted job " + job.getJobId() + " '" + job.getName() +
                 "' with " + job.getTasks().size() + " tasks");
        return job;
    }

    // ───────── Job Control ─────────

    /**
     * Cancel a job. All non-terminal tasks are cancelled immediately.
     * RUNNING tasks are also force-cancelled (workers will see the task
     * is gone on their next heartbeat).
     */
    public void cancelJob(UUID jobId) throws SQLException {
        Optional<Job> opt = jobRepo.findJob(jobId);
        if (opt.isEmpty()) throw new IllegalArgumentException("Job not found: " + jobId);

        Job job = opt.get();
        if (job.getStatus().isTerminal()) {
            throw new IllegalStateException("Cannot cancel a " + job.getStatus() + " job");
        }

        int cancelled = taskRepo.cancelNonTerminalTasks(jobId);
        jobRepo.updateJobStatus(jobId, JobStatus.CANCELLED);
        LOG.info("Cancelled job " + jobId + " (" + cancelled + " tasks cancelled)");
    }

    /**
     * Pause a job. READY and RETRYING tasks are demoted back to PENDING.
     * RUNNING tasks continue to completion (at-least-once semantics).
     * The scheduler will skip PENDING promotion for paused jobs.
     */
    public void pauseJob(UUID jobId) throws SQLException {
        Optional<Job> opt = jobRepo.findJob(jobId);
        if (opt.isEmpty()) throw new IllegalArgumentException("Job not found: " + jobId);

        Job job = opt.get();
        if (!job.getStatus().isActive()) {
            throw new IllegalStateException("Cannot pause a " + job.getStatus() + " job");
        }

        int paused = taskRepo.pauseActiveTasks(jobId);
        jobRepo.updateJobStatus(jobId, JobStatus.PAUSED);
        LOG.info("Paused job " + jobId + " (" + paused + " tasks demoted to PENDING)");
    }

    /**
     * Resume a paused job. Flips status back to RUNNING.
     * The normal scheduler tick will re-promote eligible PENDING tasks.
     */
    public void resumeJob(UUID jobId) throws SQLException {
        Optional<Job> opt = jobRepo.findJob(jobId);
        if (opt.isEmpty()) throw new IllegalArgumentException("Job not found: " + jobId);

        Job job = opt.get();
        if (job.getStatus() != JobStatus.PAUSED) {
            throw new IllegalStateException("Cannot resume a " + job.getStatus() + " job");
        }

        jobRepo.updateJobStatus(jobId, JobStatus.RUNNING);
        LOG.info("Resumed job " + jobId);
    }

    // ───────── Scheduler Loop ─────────

    public void start() {
        if (running) return;
        running = true;
        LOG.info("Scheduler loop starting (tick=" + schedulerTickMs + "ms)");

        // Main scheduling tick
        executor.scheduleWithFixedDelay(this::tick, 0, schedulerTickMs, TimeUnit.MILLISECONDS);

        // Heartbeat monitor
        executor.scheduleWithFixedDelay(this::checkHeartbeats, 5000,
                heartbeatTimeoutSeconds * 1000L / 2, TimeUnit.MILLISECONDS);

        // Retry promoter
        executor.scheduleWithFixedDelay(this::promoteRetries, 2000, 5000, TimeUnit.MILLISECONDS);

        // Timeout checker
        executor.scheduleWithFixedDelay(this::checkTimeouts, 3000, 5000, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        running = false;
        executor.shutdown();
        try {
            executor.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        LOG.info("Scheduler loop stopped");
    }

    /** One scheduling tick. */
    private void tick() {
        if (!running) return;
        try {
            // 1. Promote PENDING → READY for tasks whose deps are satisfied
            promotePendingTasks();

            // 2. Assign READY tasks to workers
            assignReadyTasks();

        } catch (Exception e) {
            LOG.log(Level.SEVERE, "Scheduler tick error", e);
        }
    }

    /**
     * Find PENDING tasks whose dependencies are all SUCCESS and
     * transition them to READY.
     */
    private void promotePendingTasks() throws SQLException {
        List<Task> promotable = taskRepo.findPromotablePendingTasks();
        if (promotable.isEmpty()) return;
        List<UUID> ids = new ArrayList<>();
        for (Task t : promotable) ids.add(t.getTaskId());
        taskRepo.bulkUpdateState(ids, TaskState.READY);
        LOG.info("Promoted " + ids.size() + " PENDING tasks to READY");
    }

    /**
     * Assign READY tasks to available workers in round-robin fashion.
     */
    private void assignReadyTasks() throws SQLException {
        List<Task> ready = taskRepo.findReadyTasks();
        if (ready.isEmpty()) return;

        List<String> workers = workerRegistry.getActiveWorkerIds();
        if (workers.isEmpty()) {
            LOG.warning("No workers available — " + ready.size() + " tasks waiting");
            return;
        }

        for (Task t : ready) {
            String worker = workers.get(roundRobinIndex % workers.size());
            roundRobinIndex++;
            boolean assigned = taskRepo.assignTask(t.getTaskId(), worker);
            if (assigned) {
                LOG.info("Assigned task " + t.getTaskId() + " → worker " + worker);
                // Notify worker (fire-and-forget HTTP call)
                workerRegistry.notifyWorker(worker, t.getTaskId());
            }
        }
    }

    /** Move RETRYING tasks whose delay elapsed back to READY. */
    private void promoteRetries() {
        if (!running) return;
        try {
            int promoted = taskRepo.promoteRetryingTasks();
            if (promoted > 0) {
                LOG.info("Promoted " + promoted + " RETRYING tasks back to READY");
            }
        } catch (Exception e) {
            LOG.log(Level.SEVERE, "Retry promotion error", e);
        }
    }

    // ───────── Task Timeouts ─────────

    /**
     * Detect RUNNING tasks that have exceeded their timeout_ms.
     * Mark them failed (which triggers retry or DLQ).
     */
    private void checkTimeouts() {
        if (!running) return;
        try {
            List<Task> timedOut = taskRepo.findTimedOutTasks();
            for (Task t : timedOut) {
                LOG.warning("Task " + t.getTaskId() + " timed out after " +
                            t.getTimeoutMs() + "ms (worker " + t.getAssignedWorker() + ")");
                TaskState newState = taskRepo.markFailed(t.getTaskId());
                LOG.info("Timed-out task " + t.getTaskId() + " → " + newState);

                if (newState == TaskState.FAILED) {
                    recordDeadLetter(t, "TIMEOUT");
                    recomputeJobStatus(t.getJobId());
                }
            }
        } catch (Exception e) {
            LOG.log(Level.SEVERE, "Timeout check error", e);
        }
    }

    // ───────── Fault Tolerance ─────────

    /**
     * Detect RUNNING tasks with stale heartbeats (worker crash).
     * Mark them as failed (which may trigger retry or permanent failure).
     */
    private void checkHeartbeats() {
        if (!running) return;
        try {
            List<Task> stale = taskRepo.findStaleTasks(heartbeatTimeoutSeconds);
            for (Task t : stale) {
                LOG.warning("Stale task detected: " + t.getTaskId() +
                            " (worker " + t.getAssignedWorker() + ")");
                TaskState newState = taskRepo.markFailed(t.getTaskId());
                LOG.info("Stale task " + t.getTaskId() + " → " + newState);

                // Recompute job status if task permanently failed
                if (newState == TaskState.FAILED) {
                    recordDeadLetter(t, "HEARTBEAT_LOST");
                    recomputeJobStatus(t.getJobId());
                }
            }
        } catch (Exception e) {
            LOG.log(Level.SEVERE, "Heartbeat check error", e);
        }
    }

    /**
     * Called when a worker reports task result.
     */
    public void onTaskResult(UUID taskId, UUID jobId, boolean success) {
        try {
            if (success) {
                taskRepo.markSuccess(taskId);
                LOG.info("Task " + taskId + " → SUCCESS");
            } else {
                TaskState newState = taskRepo.markFailed(taskId);
                LOG.info("Task " + taskId + " → " + newState);
                if (newState == TaskState.FAILED) {
                    // Look up full task info for DLQ context
                    List<Task> tasks = taskRepo.findTasksByJob(jobId);
                    for (Task t : tasks) {
                        if (t.getTaskId().equals(taskId)) {
                            recordDeadLetter(t, "RETRIES_EXHAUSTED");
                            break;
                        }
                    }
                }
            }
            recomputeJobStatus(jobId);
        } catch (SQLException e) {
            LOG.log(Level.SEVERE, "Error processing task result", e);
        }
    }

    /**
     * Write a permanently-failed task to the dead letter queue.
     * Silently no-ops if dlqRepo is null (e.g. in tests without DLQ).
     */
    private void recordDeadLetter(Task task, String reason) {
        if (dlqRepo == null) return;
        try {
            String jobName = null;
            Optional<Job> opt = jobRepo.findJob(task.getJobId());
            if (opt.isPresent()) jobName = opt.get().getName();

            dlqRepo.insertDeadLetter(
                    task.getTaskId(), task.getJobId(), task.getName(),
                    jobName, reason,
                    task.getRetryCount(), task.getMaxRetries(),
                    task.getRetryPolicy().getBackoff().name(),
                    task.getTimeoutMs(),
                    task.getAssignedWorker(),
                    task.getLastHeartbeat()   // approximate "first failed" time
            );
        } catch (SQLException e) {
            LOG.log(Level.SEVERE, "Failed to write DLQ entry for task " + task.getTaskId(), e);
        }
    }

    /** Re-derive job status from the aggregate task states. */
    private void recomputeJobStatus(UUID jobId) throws SQLException {
        // Don't override CANCELLED or PAUSED status
        Optional<Job> opt = jobRepo.findJob(jobId);
        if (opt.isPresent()) {
            JobStatus current = opt.get().getStatus();
            if (current == JobStatus.CANCELLED || current == JobStatus.PAUSED) return;
        }

        List<Task> tasks = taskRepo.findTasksByJob(jobId);
        boolean allDone = true;
        for (Task t : tasks) {
            if (t.getState() == TaskState.FAILED) {
                jobRepo.updateJobStatus(jobId, JobStatus.FAILED);
                LOG.info("Job " + jobId + " → FAILED");
                return;
            }
            if (!t.getState().isTerminal()) {
                allDone = false;
            }
        }
        if (allDone) {
            jobRepo.updateJobStatus(jobId, JobStatus.SUCCESS);
            LOG.info("Job " + jobId + " → SUCCESS");
        }
    }

    /**
     * Recovery after scheduler crash — reload state from DB
     * and resume scheduling. DB is the source of truth.
     */
    public void recoverState() {
        try {
            LOG.info("Recovering scheduler state from database...");
            List<Job> active = jobRepo.findActiveJobs();
            LOG.info("Found " + active.size() + " active jobs to resume");
            // The normal tick loop will handle PENDING→READY, assignments, etc.
            // We just need to re-check stale heartbeats for tasks that were
            // RUNNING when the old scheduler died.
            checkHeartbeats();
        } catch (SQLException e) {
            LOG.log(Level.SEVERE, "State recovery failed", e);
        }
    }

    public boolean isRunning() { return running; }
}
