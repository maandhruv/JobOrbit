package scheduler;

import model.Task;

import java.util.*;
import java.util.logging.Logger;

/**
 * Validates the DAG of tasks within a job.
 *
 * ▸ Cycle detection — rejects job at submission time if the dependency
 *   graph contains a cycle (Kahn's algorithm / topological sort).
 * ▸ Topological ordering — returns a valid execution order.
 */
public class DAGValidator {

    private static final Logger LOG = Logger.getLogger(DAGValidator.class.getName());

    /**
     * Check whether the given tasks form a valid DAG (no cycles).
     *
     * @param tasks all tasks in the job
     * @return true if the graph is acyclic
     */
    public static boolean isDAG(Collection<Task> tasks) {
        return topologicalSort(tasks) != null;
    }

    /**
     * Returns a topological ordering of the tasks, or null if a cycle exists.
     * Uses Kahn's algorithm (BFS-based).
     *
     * @param tasks all tasks in the job
     * @return ordered list or null if cycle detected
     */
    public static List<Task> topologicalSort(Collection<Task> tasks) {
        // build ID → Task map
        Map<UUID, Task> taskMap = new HashMap<>();
        for (Task t : tasks) taskMap.put(t.getTaskId(), t);

        // in-degree count
        Map<UUID, Integer> inDegree = new HashMap<>();
        for (Task t : tasks) inDegree.put(t.getTaskId(), 0);

        // adjacency list (parent → children)
        Map<UUID, List<UUID>> adj = new HashMap<>();
        for (Task t : tasks) adj.put(t.getTaskId(), new ArrayList<>());

        for (Task t : tasks) {
            for (UUID dep : t.getDependencies()) {
                // dep → t  (t depends on dep, so dep has an edge to t)
                adj.computeIfAbsent(dep, k -> new ArrayList<>()).add(t.getTaskId());
                inDegree.merge(t.getTaskId(), 1, Integer::sum);
            }
        }

        // seed queue with nodes having in-degree 0
        Queue<UUID> queue = new LinkedList<>();
        for (var entry : inDegree.entrySet()) {
            if (entry.getValue() == 0) queue.add(entry.getKey());
        }

        List<Task> sorted = new ArrayList<>();
        while (!queue.isEmpty()) {
            UUID current = queue.poll();
            sorted.add(taskMap.get(current));
            for (UUID child : adj.getOrDefault(current, List.of())) {
                int newDeg = inDegree.merge(child, -1, Integer::sum);
                if (newDeg == 0) queue.add(child);
            }
        }

        if (sorted.size() != tasks.size()) {
            LOG.warning("Cycle detected in DAG! sorted=" + sorted.size() +
                        " total=" + tasks.size());
            return null; // cycle exists
        }
        return sorted;
    }

    /**
     * Validate and throw if cycle detected (convenience for submission path).
     */
    public static void validateOrThrow(Collection<Task> tasks) {
        if (!isDAG(tasks)) {
            throw new IllegalArgumentException(
                "Job DAG contains a cycle — cannot schedule");
        }
    }
}
