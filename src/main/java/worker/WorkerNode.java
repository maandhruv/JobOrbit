package worker;

import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Worker node — a "dumb executor" that:
 *  1. Registers with the scheduler on startup.
 *  2. Executes assigned tasks.
 *  3. Sends periodic heartbeats.
 *  4. Reports success/failure back to the scheduler.
 *
 * Each worker runs its own lightweight HTTP server (see WorkerServer)
 * to receive task assignments from the scheduler.
 */
public class WorkerNode {

    private static final Logger LOG = Logger.getLogger(WorkerNode.class.getName());

    private final String workerId;
    private final String host;
    private final int port;
    private final String schedulerBaseUrl;
    private final HttpClient httpClient;

    private final ExecutorService taskExecutor;
    private final ScheduledExecutorService heartbeatExecutor;
    private final Map<UUID, Future<?>> runningTasks = new ConcurrentHashMap<>();

    private volatile boolean running = false;

    public WorkerNode(String workerId, String host, int port,
                      String schedulerBaseUrl, int maxConcurrentTasks) {
        this.workerId = workerId;
        this.host = host;
        this.port = port;
        this.schedulerBaseUrl = schedulerBaseUrl;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();
        this.taskExecutor = Executors.newFixedThreadPool(maxConcurrentTasks);
        this.heartbeatExecutor = Executors.newSingleThreadScheduledExecutor();
    }

    // ───────── Lifecycle ─────────

    public void start() throws Exception {
        running = true;

        // 1. Register with scheduler
        register();

        // 2. Start heartbeat loop
        heartbeatExecutor.scheduleAtFixedRate(this::sendHeartbeat, 0, 10, TimeUnit.SECONDS);

        LOG.info("Worker " + workerId + " started @ " + host + ":" + port);
    }

    public void stop() {
        running = false;
        heartbeatExecutor.shutdown();
        taskExecutor.shutdown();
        try {
            deregister();
        } catch (Exception e) {
            LOG.log(Level.WARNING, "Error during deregistration", e);
        }
        LOG.info("Worker " + workerId + " stopped");
    }

    // ───────── Task Execution ─────────

    /**
     * Called when the scheduler assigns a task (via HTTP POST /execute).
     * Executes the task asynchronously and reports result.
     */
    public void executeTask(UUID taskId) {
        LOG.info("Received task " + taskId);
        Future<?> future = taskExecutor.submit(() -> {
            try {
                // ── Simulate task execution ──
                // In a real system, this would load the task definition,
                // invoke the actual workload (e.g., run a shell command,
                // call an API, process data, etc.)
                LOG.info("Executing task " + taskId + "...");
                doWork(taskId);
                reportResult(taskId, true);
            } catch (Exception e) {
                LOG.log(Level.SEVERE, "Task " + taskId + " failed", e);
                reportResult(taskId, false);
            } finally {
                runningTasks.remove(taskId);
            }
        });
        runningTasks.put(taskId, future);
    }

    /**
     * Actual task work — override / replace in a real implementation.
     * This simulates a workload taking 2-10 seconds.
     */
    protected void doWork(UUID taskId) throws Exception {
        long durationMs = 2000 + ThreadLocalRandom.current().nextLong(8000);
        LOG.info("Task " + taskId + " will take " + durationMs + " ms");
        Thread.sleep(durationMs);
    }

    // ───────── Scheduler Communication ─────────

    private void register() {
        String body = "{\"workerId\":\"" + workerId + "\"," +
                      "\"host\":\"" + host + "\"," +
                      "\"port\":" + port + "}";
        post("/api/workers/register", body);
        LOG.info("Registered with scheduler");
    }

    private void deregister() {
        String body = "{\"workerId\":\"" + workerId + "\"}";
        post("/api/workers/deregister", body);
    }

    private void sendHeartbeat() {
        if (!running) return;
        try {
            String body = "{\"workerId\":\"" + workerId + "\"}";
            post("/api/workers/heartbeat", body);

            // Also send per-task heartbeats for running tasks
            for (UUID taskId : runningTasks.keySet()) {
                String taskBody = "{\"taskId\":\"" + taskId + "\"}";
                post("/api/tasks/heartbeat", taskBody);
            }
        } catch (Exception e) {
            LOG.log(Level.WARNING, "Heartbeat failed", e);
        }
    }

    private void reportResult(UUID taskId, boolean success) {
        String body = "{\"taskId\":\"" + taskId + "\"," +
                      "\"success\":" + success + "}";
        post("/api/tasks/result", body);
        LOG.info("Reported result for task " + taskId + ": " + (success ? "SUCCESS" : "FAILED"));
    }

    private void post(String path, String jsonBody) {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(schedulerBaseUrl + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
                .timeout(Duration.ofSeconds(5))
                .build();
        try {
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200) {
                LOG.warning("POST " + path + " → " + resp.statusCode());
            }
        } catch (Exception e) {
            LOG.warning("POST " + path + " failed: " + e.getMessage());
        }
    }

    // ───────── Getters ─────────

    public String getWorkerId()  { return workerId; }
    public String getHost()      { return host; }
    public int    getPort()      { return port; }
    public boolean isRunning()   { return running; }
    public int    activeTasks()  { return runningTasks.size(); }
}
