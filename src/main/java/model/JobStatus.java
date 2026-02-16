package model;

/**
 * Status of an entire job (a collection of tasks forming a DAG).
 */
public enum JobStatus {
    SUBMITTED,  // job received but not yet scheduled
    RUNNING,    // at least one task is executing
    SUCCESS,    // all tasks completed successfully
    FAILED,     // one or more tasks failed permanently
    PAUSED,     // manually paused by user
    CANCELLED;  // manually cancelled by user

    public boolean isTerminal() {
        return this == SUCCESS || this == FAILED || this == CANCELLED;
    }

    /** Can the scheduler still act on this job? */
    public boolean isActive() {
        return this == SUBMITTED || this == RUNNING;
    }
}
