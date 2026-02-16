package model;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import static org.junit.jupiter.api.Assertions.*;

class TaskStateTest {

    @Test
    @DisplayName("Only READY is assignable")
    void onlyReadyIsAssignable() {
        assertTrue(TaskState.READY.isAssignable());
        assertFalse(TaskState.PENDING.isAssignable());
        assertFalse(TaskState.RUNNING.isAssignable());
        assertFalse(TaskState.SUCCESS.isAssignable());
        assertFalse(TaskState.FAILED.isAssignable());
        assertFalse(TaskState.RETRYING.isAssignable());
        assertFalse(TaskState.CANCELLED.isAssignable());
    }

    @Test
    @DisplayName("SUCCESS, FAILED, and CANCELLED are terminal")
    void terminalStates() {
        assertTrue(TaskState.SUCCESS.isTerminal());
        assertTrue(TaskState.FAILED.isTerminal());
        assertTrue(TaskState.CANCELLED.isTerminal());
        assertFalse(TaskState.PENDING.isTerminal());
        assertFalse(TaskState.READY.isTerminal());
        assertFalse(TaskState.RUNNING.isTerminal());
        assertFalse(TaskState.RETRYING.isTerminal());
    }

    @Test
    @DisplayName("All 7 states exist")
    void allStatesExist() {
        assertEquals(7, TaskState.values().length);
    }
}
