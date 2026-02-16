package scheduler;

import model.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class DAGValidatorTest {

    private final UUID jobId = UUID.randomUUID();

    // ─── Valid DAGs ───

    @Test
    @DisplayName("Linear chain is a valid DAG")
    void linearChain() {
        // A → B → C
        Task a = task("A");
        Task b = task("B");
        Task c = task("C");
        b.addDependency(a.getTaskId());
        c.addDependency(b.getTaskId());

        assertTrue(DAGValidator.isDAG(List.of(a, b, c)));
        List<Task> sorted = DAGValidator.topologicalSort(List.of(a, b, c));
        assertNotNull(sorted);
        assertEquals(3, sorted.size());
        assertTrue(sorted.indexOf(a) < sorted.indexOf(b));
        assertTrue(sorted.indexOf(b) < sorted.indexOf(c));
    }

    @Test
    @DisplayName("Diamond DAG is valid")
    void diamondDAG() {
        //    A
        //   / \
        //  B   C
        //   \ /
        //    D
        Task a = task("A");
        Task b = task("B");
        Task c = task("C");
        Task d = task("D");
        b.addDependency(a.getTaskId());
        c.addDependency(a.getTaskId());
        d.addDependency(b.getTaskId());
        d.addDependency(c.getTaskId());

        assertTrue(DAGValidator.isDAG(List.of(a, b, c, d)));
        List<Task> sorted = DAGValidator.topologicalSort(List.of(a, b, c, d));
        assertNotNull(sorted);
        assertEquals(4, sorted.size());
        assertTrue(sorted.indexOf(a) < sorted.indexOf(b));
        assertTrue(sorted.indexOf(a) < sorted.indexOf(c));
        assertTrue(sorted.indexOf(b) < sorted.indexOf(d));
        assertTrue(sorted.indexOf(c) < sorted.indexOf(d));
    }

    @Test
    @DisplayName("Single task is a valid DAG")
    void singleTask() {
        Task a = task("A");
        assertTrue(DAGValidator.isDAG(List.of(a)));
        List<Task> sorted = DAGValidator.topologicalSort(List.of(a));
        assertNotNull(sorted);
        assertEquals(1, sorted.size());
    }

    @Test
    @DisplayName("Multiple independent tasks is a valid DAG")
    void independentTasks() {
        Task a = task("A");
        Task b = task("B");
        Task c = task("C");

        assertTrue(DAGValidator.isDAG(List.of(a, b, c)));
        List<Task> sorted = DAGValidator.topologicalSort(List.of(a, b, c));
        assertNotNull(sorted);
        assertEquals(3, sorted.size());
    }

    @Test
    @DisplayName("Wide fan-out DAG is valid")
    void fanOut() {
        // A → B, A → C, A → D, A → E
        Task a = task("A");
        Task b = task("B"); b.addDependency(a.getTaskId());
        Task c = task("C"); c.addDependency(a.getTaskId());
        Task d = task("D"); d.addDependency(a.getTaskId());
        Task e = task("E"); e.addDependency(a.getTaskId());

        assertTrue(DAGValidator.isDAG(List.of(a, b, c, d, e)));
    }

    @Test
    @DisplayName("Wide fan-in DAG is valid")
    void fanIn() {
        // B, C, D all → E
        Task b = task("B");
        Task c = task("C");
        Task d = task("D");
        Task e = task("E");
        e.addDependency(b.getTaskId());
        e.addDependency(c.getTaskId());
        e.addDependency(d.getTaskId());

        assertTrue(DAGValidator.isDAG(List.of(b, c, d, e)));
    }

    // ─── Invalid DAGs (cycles) ───

    @Test
    @DisplayName("Simple 2-node cycle detected")
    void simpleCycle() {
        // A ↔ B
        Task a = task("A");
        Task b = task("B");
        a.addDependency(b.getTaskId());
        b.addDependency(a.getTaskId());

        assertFalse(DAGValidator.isDAG(List.of(a, b)));
        assertNull(DAGValidator.topologicalSort(List.of(a, b)));
    }

    @Test
    @DisplayName("3-node cycle detected")
    void threeNodeCycle() {
        // A → B → C → A
        Task a = task("A");
        Task b = task("B");
        Task c = task("C");
        b.addDependency(a.getTaskId());
        c.addDependency(b.getTaskId());
        a.addDependency(c.getTaskId());

        assertFalse(DAGValidator.isDAG(List.of(a, b, c)));
    }

    @Test
    @DisplayName("Self-loop detected")
    void selfLoop() {
        Task a = task("A");
        a.addDependency(a.getTaskId());

        assertFalse(DAGValidator.isDAG(List.of(a)));
    }

    @Test
    @DisplayName("Cycle embedded in larger graph detected")
    void embeddedCycle() {
        // A → B → C → D → B  (cycle B-C-D), E depends on A (valid branch)
        Task a = task("A");
        Task b = task("B"); b.addDependency(a.getTaskId());
        Task c = task("C"); c.addDependency(b.getTaskId());
        Task d = task("D"); d.addDependency(c.getTaskId());
        b.addDependency(d.getTaskId()); // back-edge
        Task e = task("E"); e.addDependency(a.getTaskId());

        assertFalse(DAGValidator.isDAG(List.of(a, b, c, d, e)));
    }

    @Test
    @DisplayName("validateOrThrow throws on cycle")
    void validateOrThrowCycle() {
        Task a = task("A");
        Task b = task("B");
        a.addDependency(b.getTaskId());
        b.addDependency(a.getTaskId());

        var ex = assertThrows(IllegalArgumentException.class,
            () -> DAGValidator.validateOrThrow(List.of(a, b)));
        assertTrue(ex.getMessage().contains("cycle"));
    }

    @Test
    @DisplayName("validateOrThrow passes on valid DAG")
    void validateOrThrowValid() {
        Task a = task("A");
        Task b = task("B");
        b.addDependency(a.getTaskId());

        assertDoesNotThrow(() -> DAGValidator.validateOrThrow(List.of(a, b)));
    }

    // ─── Helper ───

    private Task task(String name) {
        return new Task(UUID.randomUUID(), jobId, name, RetryPolicy.DEFAULT);
    }
}
