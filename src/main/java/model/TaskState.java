package model;

/**
 * Task lifecycle states.
 *
 * State transitions:
 *   PENDING  → (deps satisfied)  → READY
 *   READY    → (assigned)        → RUNNING
 *   RUNNING  → (success)         → SUCCESS
 *   RUNNING  → (fail + retries)  → RETRYING → READY
 *   RUNNING  → (fail + no retry) → FAILED
 */
public enum TaskState {
    PENDING,    // task exists but dependencies not met
    READY,      // deps met, waiting for a worker
    RUNNING,    // assigned to a worker
    SUCCESS,    // finished successfully
    FAILED,     // failed permanently (retries exhausted)
    RETRYING,   // failed but will retry after delay
    CANCELLED;  // parent job was cancelled

    /** Can the task be picked up by a worker? */
    public boolean isAssignable() {
        return this == READY;
    }

    /** Is the task in a terminal state? */
    public boolean isTerminal() {
        return this == SUCCESS || this == FAILED || this == CANCELLED;
    }
}
