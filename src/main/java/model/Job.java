package model;

import java.time.Instant;
import java.util.*;

/**
 * A logical workflow that owns a DAG of tasks.
 * Has an optional cron schedule or runs on manual trigger.
 */
public class Job {

    private final UUID jobId;
    private final String name;
    private final String cronSchedule;  // null = manual trigger only
    private JobStatus status;
    private final Instant createdAt;
    private final Map<UUID, Task> tasks;          // taskId → Task
    private final Map<UUID, Set<UUID>> adjacency; // taskId → set of dependents

    public Job(UUID jobId, String name, String cronSchedule) {
        this.jobId = jobId;
        this.name = name;
        this.cronSchedule = cronSchedule;
        this.status = JobStatus.SUBMITTED;
        this.createdAt = Instant.now();
        this.tasks = new LinkedHashMap<>();
        this.adjacency = new HashMap<>();
    }

    // --- Getters ---
    public UUID getJobId()            { return jobId; }
    public String getName()           { return name; }
    public String getCronSchedule()   { return cronSchedule; }
    public JobStatus getStatus()      { return status; }
    public Instant getCreatedAt()     { return createdAt; }
    public Collection<Task> getTasks(){ return Collections.unmodifiableCollection(tasks.values()); }
    public Task getTask(UUID taskId)  { return tasks.get(taskId); }
    public boolean isCron()           { return cronSchedule != null && !cronSchedule.isBlank(); }

    // --- Mutations ---

    public void setStatus(JobStatus status) { this.status = status; }

    public void addTask(Task task) {
        tasks.put(task.getTaskId(), task);
        adjacency.putIfAbsent(task.getTaskId(), new HashSet<>());
    }

    /** Register that `taskId` depends on `dependsOnId`. */
    public void addDependency(UUID taskId, UUID dependsOnId) {
        if (!tasks.containsKey(taskId) || !tasks.containsKey(dependsOnId)) {
            throw new IllegalArgumentException("Both tasks must belong to this job");
        }
        tasks.get(taskId).addDependency(dependsOnId);
        adjacency.computeIfAbsent(dependsOnId, k -> new HashSet<>()).add(taskId);
    }

    /** Get tasks that this task directly depends on. */
    public Set<UUID> getDependencies(UUID taskId) {
        Task t = tasks.get(taskId);
        return t != null ? t.getDependencies() : Collections.emptySet();
    }

    /** Get tasks that directly depend on the given task. */
    public Set<UUID> getDependents(UUID taskId) {
        return adjacency.getOrDefault(taskId, Collections.emptySet());
    }

    /** Get all root tasks (no dependencies). */
    public List<Task> getRootTasks() {
        List<Task> roots = new ArrayList<>();
        for (Task t : tasks.values()) {
            if (t.getDependencies().isEmpty()) {
                roots.add(t);
            }
        }
        return roots;
    }

    /**
     * Recompute overall job status from task states.
     * - Any task FAILED ⇒ job FAILED
     * - All tasks SUCCESS ⇒ job SUCCESS
     * - Otherwise ⇒ job RUNNING
     */
    public JobStatus recomputeStatus() {
        boolean allDone = true;
        for (Task t : tasks.values()) {
            if (t.getState() == TaskState.FAILED) {
                this.status = JobStatus.FAILED;
                return status;
            }
            if (!t.getState().isTerminal()) {
                allDone = false;
            }
        }
        this.status = allDone ? JobStatus.SUCCESS : JobStatus.RUNNING;
        return status;
    }

    @Override
    public String toString() {
        return "Job{" + jobId + " '" + name + "' " + status +
               " tasks=" + tasks.size() + "}";
    }
}
