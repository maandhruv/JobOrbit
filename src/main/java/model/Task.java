package model;

import java.time.Instant;
import java.util.*;

/**
 * Smallest executable unit in the system.
 * Belongs to a Job. Can depend on other Tasks (forming a DAG).
 * Must be idempotent by design.
 */
public class Task {

    private final UUID taskId;
    private final UUID jobId;
    private final String name;
    private TaskState state;
    private int retryCount;
    private final int maxRetries;
    private String assignedWorker;
    private Instant lastHeartbeat;
    private Instant nextRetryTime;
    private final RetryPolicy retryPolicy;
    private long timeoutMs;  // 0 means no timeout
    private final Set<UUID> dependencies; // task IDs this task depends on

    public Task(UUID taskId, UUID jobId, String name, RetryPolicy retryPolicy) {
        this(taskId, jobId, name, retryPolicy, 0L);
    }

    public Task(UUID taskId, UUID jobId, String name, RetryPolicy retryPolicy, long timeoutMs) {
        this.taskId = taskId;
        this.jobId = jobId;
        this.name = name;
        this.state = TaskState.PENDING;
        this.retryCount = 0;
        this.retryPolicy = retryPolicy != null ? retryPolicy : RetryPolicy.DEFAULT;
        this.maxRetries = this.retryPolicy.getMaxRetries();
        this.timeoutMs = timeoutMs;
        this.dependencies = new HashSet<>();
    }

    // --- Getters ---
    public UUID getTaskId()             { return taskId; }
    public UUID getJobId()              { return jobId; }
    public String getName()             { return name; }
    public TaskState getState()         { return state; }
    public int getRetryCount()          { return retryCount; }
    public int getMaxRetries()          { return maxRetries; }
    public String getAssignedWorker()   { return assignedWorker; }
    public Instant getLastHeartbeat()   { return lastHeartbeat; }
    public Instant getNextRetryTime()   { return nextRetryTime; }
    public RetryPolicy getRetryPolicy() { return retryPolicy; }
    public long getTimeoutMs()          { return timeoutMs; }
    public Set<UUID> getDependencies()  { return Collections.unmodifiableSet(dependencies); }

    // --- State transitions ---

    public void addDependency(UUID depTaskId) {
        dependencies.add(depTaskId);
    }

    /** Mark task as READY (deps satisfied). */
    public void markReady() {
        if (state != TaskState.PENDING && state != TaskState.RETRYING) {
            throw new IllegalStateException("Cannot move to READY from " + state);
        }
        this.state = TaskState.READY;
    }

    /** Assign to a worker → RUNNING. */
    public void assignTo(String workerId) {
        if (state != TaskState.READY) {
            throw new IllegalStateException("Cannot assign from " + state);
        }
        this.state = TaskState.RUNNING;
        this.assignedWorker = workerId;
        this.lastHeartbeat = Instant.now();
    }

    /** Worker reports success → SUCCESS. */
    public void markSuccess() {
        if (state != TaskState.RUNNING) {
            throw new IllegalStateException("Cannot mark SUCCESS from " + state);
        }
        this.state = TaskState.SUCCESS;
        this.assignedWorker = null;
    }

    /**
     * Worker reports failure or heartbeat timeout.
     * If retries remain → RETRYING, else → FAILED.
     */
    public void markFailed() {
        if (state != TaskState.RUNNING) {
            throw new IllegalStateException("Cannot mark FAILED from " + state);
        }
        this.assignedWorker = null;
        this.retryCount++;
        if (retryCount <= maxRetries) {
            this.state = TaskState.RETRYING;
            long delay = retryPolicy.delayForAttempt(retryCount);
            this.nextRetryTime = Instant.now().plusMillis(delay);
        } else {
            this.state = TaskState.FAILED;
        }
    }

    /** Reset a RETRYING task back to READY when the retry time has elapsed. */
    public void retryNow() {
        if (state != TaskState.RETRYING) {
            throw new IllegalStateException("Cannot retry from " + state);
        }
        this.state = TaskState.READY;
        this.nextRetryTime = null;
    }

    /** Heartbeat from worker. */
    public void heartbeat() {
        this.lastHeartbeat = Instant.now();
    }

    // --- Setters for DB hydration ---
    public void setState(TaskState s)            { this.state = s; }
    public void setRetryCount(int c)             { this.retryCount = c; }
    public void setAssignedWorker(String w)       { this.assignedWorker = w; }
    public void setLastHeartbeat(Instant t)       { this.lastHeartbeat = t; }
    public void setNextRetryTime(Instant t)       { this.nextRetryTime = t; }
    public void setTimeoutMs(long ms)              { this.timeoutMs = ms; }

    @Override
    public String toString() {
        return "Task{" + taskId + " '" + name + "' " + state +
               " retry=" + retryCount + "/" + maxRetries +
               " timeout=" + timeoutMs + "ms" +
               " worker=" + assignedWorker + "}";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Task t)) return false;
        return taskId.equals(t.taskId);
    }

    @Override
    public int hashCode() {
        return taskId.hashCode();
    }
}
