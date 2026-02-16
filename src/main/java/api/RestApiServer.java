package api;

import com.sun.net.httpserver.*;
import db.*;
import model.*;
import scheduler.*;

import java.io.*;
import java.net.InetSocketAddress;
import java.sql.*;
import java.util.*;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * REST API server for the scheduler service.
 * Uses JDK's built-in com.sun.net.httpserver (zero external HTTP deps).
 *
 * ─── Endpoints ───────────────────────────────────────────────
 *
 * Dashboard
 *   GET    /                      Dashboard UI (static)
 *   GET    /static/*              Static files (CSS, JS)
 *
 * Jobs
 *   POST   /api/jobs              Submit a new job
 *   GET    /api/jobs              List all jobs (with task counts)
 *   GET    /api/jobs/{id}         Get job detail + tasks + DAG
 *   POST   /api/jobs/{id}/cancel  Cancel a running job
 *   POST   /api/jobs/{id}/pause   Pause a running job
 *   POST   /api/jobs/{id}/resume  Resume a paused job
 *
 * Tasks
 *   POST   /api/tasks/result      Worker reports task result
 *   POST   /api/tasks/heartbeat   Worker heartbeat for a task
 *
 * Workers
 *   POST   /api/workers/register    Worker self-registration
 *   POST   /api/workers/deregister  Worker leaving
 *   POST   /api/workers/heartbeat   Worker-level heartbeat
 *   GET    /api/workers             List workers with full details
 *
 * Dead Letter Queue
 *   GET    /api/dlq               List all DLQ entries
 *   GET    /api/dlq/{jobId}       DLQ entries for a specific job
 *
 * Rate Limiting
 *   GET    /api/ratelimit/stats   Rate limiter metrics
 *
 * Health
 *   GET    /health                Liveness probe
 */
public class RestApiServer {

    private static final Logger LOG = Logger.getLogger(RestApiServer.class.getName());

    private final HttpServer server;
    private final SchedulerService scheduler;
    private final JobRepository jobRepo;
    private final TaskRepository taskRepo;
    private final WorkerRegistry workerRegistry;
    private final DeadLetterRepository dlqRepo;
    private final RateLimiter rateLimiter;

    public RestApiServer(int port,
                         SchedulerService scheduler,
                         JobRepository jobRepo,
                         TaskRepository taskRepo,
                         WorkerRegistry workerRegistry,
                         DeadLetterRepository dlqRepo,
                         RateLimiter rateLimiter) throws IOException {
        this.server = HttpServer.create(new InetSocketAddress(port), 0);
        this.scheduler = scheduler;
        this.jobRepo = jobRepo;
        this.taskRepo = taskRepo;
        this.workerRegistry = workerRegistry;
        this.dlqRepo = dlqRepo;
        this.rateLimiter = rateLimiter;

        // ── Register handlers ──
        server.createContext("/api/jobs",                this::handleJobs);
        server.createContext("/api/tasks/result",        this::handleTaskResult);
        server.createContext("/api/tasks/heartbeat",     this::handleTaskHeartbeat);
        server.createContext("/api/workers/register",    this::handleWorkerRegister);
        server.createContext("/api/workers/deregister",  this::handleWorkerDeregister);
        server.createContext("/api/workers/heartbeat",   this::handleWorkerHeartbeat);
        server.createContext("/api/workers",             this::handleWorkersList);
        server.createContext("/api/dlq",                 this::handleDlq);
        server.createContext("/api/ratelimit/stats",     this::handleRateLimitStats);
        server.createContext("/health",                  this::handleHealth);
        server.createContext("/",                        this::handleStatic);
    }

    public void start() {
        server.start();
        LOG.info("REST API server started on port " + server.getAddress().getPort());
        LOG.info("Dashboard available at http://localhost:" + server.getAddress().getPort() + "/");
    }

    public void stop() {
        server.stop(2);
    }

    // ───────────────────────── Job Endpoints ─────────────────────────

    private void handleJobs(HttpExchange ex) throws IOException {
        if (applyRateLimit(ex)) return;
        try {
            String path = ex.getRequestURI().getPath();

            if ("POST".equals(ex.getRequestMethod()) && path.equals("/api/jobs")) {
                handleSubmitJob(ex);
            } else if ("POST".equals(ex.getRequestMethod()) && path.endsWith("/cancel")) {
                String idStr = path.replace("/api/jobs/", "").replace("/cancel", "");
                handleCancelJob(ex, UUID.fromString(idStr));
            } else if ("POST".equals(ex.getRequestMethod()) && path.endsWith("/pause")) {
                String idStr = path.replace("/api/jobs/", "").replace("/pause", "");
                handlePauseJob(ex, UUID.fromString(idStr));
            } else if ("POST".equals(ex.getRequestMethod()) && path.endsWith("/resume")) {
                String idStr = path.replace("/api/jobs/", "").replace("/resume", "");
                handleResumeJob(ex, UUID.fromString(idStr));
            } else if ("GET".equals(ex.getRequestMethod())) {
                if (path.equals("/api/jobs")) {
                    handleListJobs(ex);
                } else {
                    // /api/jobs/{id}
                    String idStr = path.substring("/api/jobs/".length());
                    handleGetJob(ex, UUID.fromString(idStr));
                }
            } else {
                sendJson(ex, 405, "{\"error\":\"Method not allowed\"}");
            }
        } catch (Exception e) {
            LOG.log(Level.SEVERE, "Error handling /api/jobs", e);
            sendJson(ex, 500, "{\"error\":\"" + e.getMessage() + "\"}");
        }
    }

    /**
     * POST /api/jobs
     *
     * Expected JSON body:
     * {
     *   "name": "ETL Pipeline",
     *   "schedule": "0 2 * * *",             // optional cron
     *   "tasks": [
     *     {
     *       "name": "extract",
     *       "dependsOn": [],
     *       "maxRetries": 3,
     *       "backoff": "EXPONENTIAL",
     *       "initialDelayMs": 10000
     *     },
     *     {
     *       "name": "transform",
     *       "dependsOn": ["extract"]
     *     },
     *     {
     *       "name": "load",
     *       "dependsOn": ["transform"]
     *     }
     *   ]
     * }
     */
    private void handleSubmitJob(HttpExchange ex) throws IOException {
        String body = new String(ex.getRequestBody().readAllBytes());

        try {
            // ── Parse job ──
            String jobName   = extractJsonValue(body, "name");
            String schedule  = extractJsonValue(body, "schedule");
            UUID jobId       = UUID.randomUUID();
            Job job          = new Job(jobId, jobName, schedule);

            // ── Parse tasks ──
            Map<String, UUID> nameToId = new LinkedHashMap<>();
            List<String[]> rawTasks = parseTaskArray(body);

            for (String[] raw : rawTasks) {
                String tName       = raw[0];
                String depsStr     = raw[1];
                int maxRetries     = raw[2] != null ? Integer.parseInt(raw[2]) : 3;
                String backoff     = raw[3] != null ? raw[3] : "EXPONENTIAL";
                long initDelay     = raw[4] != null ? Long.parseLong(raw[4]) : 10000;
                long timeoutMs     = raw[5] != null ? Long.parseLong(raw[5]) : 0;

                UUID taskId = UUID.randomUUID();
                nameToId.put(tName, taskId);

                RetryPolicy rp = new RetryPolicy(maxRetries,
                        BackoffStrategy.valueOf(backoff), initDelay);
                Task task = new Task(taskId, jobId, tName, rp, timeoutMs);
                job.addTask(task);
            }

            // ── Wire dependencies by name ──
            int ti = 0;
            for (String[] raw : rawTasks) {
                String depsStr = raw[1];
                UUID taskId = nameToId.get(raw[0]);
                if (depsStr != null && !depsStr.isBlank()) {
                    for (String dep : depsStr.split(",")) {
                        dep = dep.trim().replaceAll("\"", "");
                        if (dep.isEmpty()) continue;
                        UUID depId = nameToId.get(dep);
                        if (depId == null) throw new IllegalArgumentException(
                                "Unknown dependency '" + dep + "' in task '" + raw[0] + "'");
                        job.addDependency(taskId, depId);
                    }
                }
                ti++;
            }

            // ── Submit ──
            Job submitted = scheduler.submitJob(job);

            String resp = "{\"jobId\":\"" + submitted.getJobId() + "\"," +
                          "\"status\":\"" + submitted.getStatus() + "\"," +
                          "\"taskCount\":" + submitted.getTasks().size() + "}";
            sendJson(ex, 201, resp);

        } catch (IllegalArgumentException e) {
            sendJson(ex, 400, "{\"error\":\"" + e.getMessage() + "\"}");
        } catch (SQLException e) {
            LOG.log(Level.SEVERE, "DB error submitting job", e);
            sendJson(ex, 500, "{\"error\":\"Database error\"}");
        }
    }

    /** GET /api/jobs */
    private void handleListJobs(HttpExchange ex) throws IOException, SQLException {
        List<Job> jobs = jobRepo.findAllJobs();
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < jobs.size(); i++) {
            Job j = jobs.get(i);
            if (i > 0) sb.append(",");
            List<Task> tasks = taskRepo.findTasksByJob(j.getJobId());
            int total = tasks.size(), done = 0, running = 0, failed = 0;
            for (Task t : tasks) {
                if (t.getState() == TaskState.SUCCESS) done++;
                else if (t.getState() == TaskState.RUNNING) running++;
                else if (t.getState() == TaskState.FAILED) failed++;
            }
            sb.append("{\"jobId\":\"").append(j.getJobId())
              .append("\",\"name\":\"").append(j.getName())
              .append("\",\"status\":\"").append(j.getStatus())
              .append("\",\"schedule\":\"").append(j.getCronSchedule() != null ? j.getCronSchedule() : "")
              .append("\",\"createdAt\":\"").append(j.getCreatedAt())
              .append("\",\"taskCount\":").append(total)
              .append(",\"tasksDone\":").append(done)
              .append(",\"tasksRunning\":").append(running)
              .append(",\"tasksFailed\":").append(failed)
              .append("}");
        }
        sb.append("]");
        sendJson(ex, 200, sb.toString());
    }

    /** GET /api/jobs/{id} */
    private void handleGetJob(HttpExchange ex, UUID jobId) throws IOException, SQLException {
        Optional<Job> opt = jobRepo.findJob(jobId);
        if (opt.isEmpty()) {
            sendJson(ex, 404, "{\"error\":\"Job not found\"}");
            return;
        }
        Job job = opt.get();
        List<Task> tasks = taskRepo.findTasksByJob(jobId);

        StringBuilder sb = new StringBuilder();
        sb.append("{\"jobId\":\"").append(job.getJobId())
          .append("\",\"name\":\"").append(job.getName())
          .append("\",\"status\":\"").append(job.getStatus())
          .append("\",\"createdAt\":\"").append(job.getCreatedAt())
          .append("\",\"schedule\":\"").append(job.getCronSchedule() != null ? job.getCronSchedule() : "")
          .append("\",\"tasks\":[");
        for (int i = 0; i < tasks.size(); i++) {
            Task t = tasks.get(i);
            if (i > 0) sb.append(",");
            sb.append("{\"taskId\":\"").append(t.getTaskId())
              .append("\",\"name\":\"").append(t.getName())
              .append("\",\"state\":\"").append(t.getState())
              .append("\",\"retryCount\":").append(t.getRetryCount())
              .append(",\"maxRetries\":").append(t.getMaxRetries())
              .append(",\"timeoutMs\":").append(t.getTimeoutMs())
              .append(",\"assignedWorker\":\"").append(t.getAssignedWorker() != null ? t.getAssignedWorker() : "")
              .append("\",\"lastHeartbeat\":\"").append(t.getLastHeartbeat() != null ? t.getLastHeartbeat() : "")
              .append("\",\"nextRetryTime\":\"").append(t.getNextRetryTime() != null ? t.getNextRetryTime() : "")
              .append("\",\"dependencies\":[");
            int di = 0;
            for (UUID dep : t.getDependencies()) {
                if (di++ > 0) sb.append(",");
                sb.append("\"").append(dep).append("\"");
            }
            sb.append("]}");
        }
        sb.append("]}");
        sendJson(ex, 200, sb.toString());
    }

    // ───────────────────── Job Control Endpoints ─────────────────────

    /** POST /api/jobs/{id}/cancel */
    private void handleCancelJob(HttpExchange ex, UUID jobId) throws IOException {
        try {
            scheduler.cancelJob(jobId);
            sendJson(ex, 200, "{\"jobId\":\"" + jobId + "\",\"status\":\"CANCELLED\"}");
        } catch (IllegalArgumentException e) {
            sendJson(ex, 404, "{\"error\":\"" + e.getMessage() + "\"}");
        } catch (IllegalStateException e) {
            sendJson(ex, 409, "{\"error\":\"" + e.getMessage() + "\"}");
        } catch (SQLException e) {
            LOG.log(Level.SEVERE, "DB error cancelling job", e);
            sendJson(ex, 500, "{\"error\":\"Database error\"}");
        }
    }

    /** POST /api/jobs/{id}/pause */
    private void handlePauseJob(HttpExchange ex, UUID jobId) throws IOException {
        try {
            scheduler.pauseJob(jobId);
            sendJson(ex, 200, "{\"jobId\":\"" + jobId + "\",\"status\":\"PAUSED\"}");
        } catch (IllegalArgumentException e) {
            sendJson(ex, 404, "{\"error\":\"" + e.getMessage() + "\"}");
        } catch (IllegalStateException e) {
            sendJson(ex, 409, "{\"error\":\"" + e.getMessage() + "\"}");
        } catch (SQLException e) {
            LOG.log(Level.SEVERE, "DB error pausing job", e);
            sendJson(ex, 500, "{\"error\":\"Database error\"}");
        }
    }

    /** POST /api/jobs/{id}/resume */
    private void handleResumeJob(HttpExchange ex, UUID jobId) throws IOException {
        try {
            scheduler.resumeJob(jobId);
            sendJson(ex, 200, "{\"jobId\":\"" + jobId + "\",\"status\":\"RUNNING\"}");
        } catch (IllegalArgumentException e) {
            sendJson(ex, 404, "{\"error\":\"" + e.getMessage() + "\"}");
        } catch (IllegalStateException e) {
            sendJson(ex, 409, "{\"error\":\"" + e.getMessage() + "\"}");
        } catch (SQLException e) {
            LOG.log(Level.SEVERE, "DB error resuming job", e);
            sendJson(ex, 500, "{\"error\":\"Database error\"}");
        }
    }

    // ─────────────────── Dead Letter Queue Endpoints ───────────────────

    /**
     * GET /api/dlq            → list all DLQ entries
     * GET /api/dlq/{jobId}    → list DLQ entries for a job
     */
    private void handleDlq(HttpExchange ex) throws IOException {
        if (applyRateLimit(ex)) return;
        if (!"GET".equals(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"Method not allowed\"}"); return;
        }
        try {
            String path = ex.getRequestURI().getPath();
            List<Map<String, Object>> entries;
            if (path.equals("/api/dlq")) {
                entries = dlqRepo.findAll();
            } else {
                String idStr = path.substring("/api/dlq/".length());
                entries = dlqRepo.findByJob(UUID.fromString(idStr));
            }
            StringBuilder sb = new StringBuilder("[");
            for (int i = 0; i < entries.size(); i++) {
                if (i > 0) sb.append(",");
                sb.append(mapToJson(entries.get(i)));
            }
            sb.append("]");
            sendJson(ex, 200, sb.toString());
        } catch (Exception e) {
            LOG.log(Level.SEVERE, "DLQ query error", e);
            sendJson(ex, 500, "{\"error\":\"" + e.getMessage() + "\"}");
        }
    }

    /** Convert a Map to a minimal JSON string. */
    private String mapToJson(Map<String, Object> map) {
        StringBuilder sb = new StringBuilder("{");
        int i = 0;
        for (var entry : map.entrySet()) {
            if (i++ > 0) sb.append(",");
            sb.append("\"").append(entry.getKey()).append("\":");
            Object v = entry.getValue();
            if (v == null) {
                sb.append("null");
            } else if (v instanceof Number) {
                sb.append(v);
            } else {
                sb.append("\"").append(v).append("\"");
            }
        }
        sb.append("}");
        return sb.toString();
    }

    // ───────────────────────── Task Endpoints ─────────────────────────

    /** POST /api/tasks/result  { taskId, jobId, success } */
    private void handleTaskResult(HttpExchange ex) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"Method not allowed\"}"); return;
        }
        String body = new String(ex.getRequestBody().readAllBytes());
        String taskIdStr = extractJsonValue(body, "taskId");
        String jobIdStr  = extractJsonValue(body, "jobId");
        String successStr = extractJsonValue(body, "success");

        if (taskIdStr == null || successStr == null) {
            sendJson(ex, 400, "{\"error\":\"Missing taskId or success\"}"); return;
        }
        UUID taskId = UUID.fromString(taskIdStr);
        // Resolve jobId: from body, or look it up from DB
        UUID jobId;
        if (jobIdStr != null) {
            jobId = UUID.fromString(jobIdStr);
        } else {
            try {
                jobId = taskRepo.findJobIdByTaskId(taskId);
            } catch (SQLException e) {
                LOG.log(Level.WARNING, "Failed to look up jobId for task " + taskId, e);
                jobId = null;
            }
        }
        boolean success = Boolean.parseBoolean(successStr);

        if (jobId != null) {
            scheduler.onTaskResult(taskId, jobId, success);
        }
        sendJson(ex, 200, "{\"status\":\"ok\"}");
    }

    /** POST /api/tasks/heartbeat  { taskId } */
    private void handleTaskHeartbeat(HttpExchange ex) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"Method not allowed\"}"); return;
        }
        String body = new String(ex.getRequestBody().readAllBytes());
        String taskIdStr = extractJsonValue(body, "taskId");
        if (taskIdStr == null) {
            sendJson(ex, 400, "{\"error\":\"Missing taskId\"}"); return;
        }
        try {
            taskRepo.recordHeartbeat(UUID.fromString(taskIdStr));
        } catch (SQLException e) {
            LOG.log(Level.WARNING, "Heartbeat DB error", e);
        }
        sendJson(ex, 200, "{\"status\":\"ok\"}");
    }

    // ───────────────────────── Worker Endpoints ─────────────────────────

    /** POST /api/workers/register  { workerId, host, port } */
    private void handleWorkerRegister(HttpExchange ex) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"Method not allowed\"}"); return;
        }
        String body = new String(ex.getRequestBody().readAllBytes());
        String wid  = extractJsonValue(body, "workerId");
        String host = extractJsonValue(body, "host");
        String port = extractJsonValue(body, "port");
        try {
            workerRegistry.registerWorker(wid, host, Integer.parseInt(port));
            sendJson(ex, 200, "{\"status\":\"registered\"}");
        } catch (SQLException e) {
            sendJson(ex, 500, "{\"error\":\"DB error\"}");
        }
    }

    /** POST /api/workers/deregister  { workerId } */
    private void handleWorkerDeregister(HttpExchange ex) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"Method not allowed\"}"); return;
        }
        String body = new String(ex.getRequestBody().readAllBytes());
        String wid = extractJsonValue(body, "workerId");
        try {
            workerRegistry.deregisterWorker(wid);
            sendJson(ex, 200, "{\"status\":\"deregistered\"}");
        } catch (SQLException e) {
            sendJson(ex, 500, "{\"error\":\"DB error\"}");
        }
    }

    /** POST /api/workers/heartbeat  { workerId } */
    private void handleWorkerHeartbeat(HttpExchange ex) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"Method not allowed\"}"); return;
        }
        String body = new String(ex.getRequestBody().readAllBytes());
        String wid = extractJsonValue(body, "workerId");
        try {
            workerRegistry.workerHeartbeat(wid);
            sendJson(ex, 200, "{\"status\":\"ok\"}");
        } catch (SQLException e) {
            sendJson(ex, 500, "{\"error\":\"DB error\"}");
        }
    }

    /** GET /api/workers — returns full worker details */
    private void handleWorkersList(HttpExchange ex) throws IOException {
        if (applyRateLimit(ex)) return;
        if (!"GET".equals(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"Method not allowed\"}"); return;
        }
        try {
            List<Map<String, String>> workers = workerRegistry.getAllWorkers();
            StringBuilder sb = new StringBuilder("[");
            for (int i = 0; i < workers.size(); i++) {
                if (i > 0) sb.append(",");
                Map<String, String> w = workers.get(i);
                sb.append("{\"workerId\":\"").append(w.get("workerId"))
                  .append("\",\"host\":\"").append(w.get("host"))
                  .append("\",\"port\":").append(w.get("port"))
                  .append(",\"status\":\"").append(w.get("status"))
                  .append("\",\"lastHeartbeat\":\"").append(w.get("lastHeartbeat"))
                  .append("\",\"registeredAt\":\"").append(w.get("registeredAt"))
                  .append("\"}");
            }
            sb.append("]");
            sendJson(ex, 200, sb.toString());
        } catch (SQLException e) {
            LOG.log(Level.SEVERE, "Failed to list workers", e);
            sendJson(ex, 500, "{\"error\":\"Database error\"}");
        }
    }

    // ───────────────────────── Health ─────────────────────────

    private void handleHealth(HttpExchange ex) throws IOException {
        if (applyRateLimit(ex)) return;
        sendJson(ex, 200, "{\"status\":\"up\",\"leader\":" + scheduler.isRunning() + "}");
    }

    /** GET /api/ratelimit/stats — rate limiter metrics */
    private void handleRateLimitStats(HttpExchange ex) throws IOException {
        sendJson(ex, 200,
            "{\"enabled\":" + rateLimiter.isEnabled() +
            ",\"totalRequests\":" + rateLimiter.getTotalRequests() +
            ",\"totalRejected\":" + rateLimiter.getTotalRejected() +
            ",\"activeClients\":" + rateLimiter.getActiveClients() + "}");
    }

    // ───────────────── Rate-Limit Filter ──────────────────

    /**
     * Apply rate limiting to the request.  Returns true if the request
     * was rejected (429 already sent), false if it may proceed.
     */
    private boolean applyRateLimit(HttpExchange ex) throws IOException {
        String clientIp = ex.getRemoteAddress().getAddress().getHostAddress();
        RateLimiter.Decision d = rateLimiter.tryAcquire(clientIp);

        if (d.isAllowed()) {
            ex.getResponseHeaders().set("X-RateLimit-Remaining",
                    String.valueOf(d.getRemaining()));
            return false;
        }

        // 429 Too Many Requests
        ex.getResponseHeaders().set("Retry-After",
                String.valueOf((d.getRetryAfterMs() + 999) / 1000)); // round up to seconds
        ex.getResponseHeaders().set("X-RateLimit-Remaining", "0");
        sendJson(ex, 429,
                "{\"error\":\"Too many requests\",\"retryAfterMs\":" +
                d.getRetryAfterMs() + "}");
        return true;
    }

    // ───────────────────── Static File Serving ─────────────────────

    private static final Map<String, String> MIME_TYPES = Map.of(
        "html", "text/html",
        "css",  "text/css",
        "js",   "application/javascript",
        "json", "application/json",
        "png",  "image/png",
        "svg",  "image/svg+xml",
        "ico",  "image/x-icon"
    );

    /**
     * Serves the dashboard and static files from the classpath (/static/).
     * GET / → index.html, GET /style.css → style.css, etc.
     */
    private void handleStatic(HttpExchange ex) throws IOException {
        if (!"GET".equals(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"Method not allowed\"}"); return;
        }
        String path = ex.getRequestURI().getPath();
        if (path.equals("/") || path.equals("/dashboard")) path = "/index.html";

        // Security: prevent path traversal
        if (path.contains("..")) {
            sendJson(ex, 400, "{\"error\":\"Invalid path\"}"); return;
        }

        String resourcePath = "/static" + path;
        try (InputStream is = getClass().getResourceAsStream(resourcePath)) {
            if (is == null) {
                sendJson(ex, 404, "{\"error\":\"Not found\"}"); return;
            }
            byte[] data = is.readAllBytes();
            String ext = path.contains(".") ? path.substring(path.lastIndexOf('.') + 1) : "html";
            String contentType = MIME_TYPES.getOrDefault(ext, "application/octet-stream");
            ex.getResponseHeaders().set("Content-Type", contentType);
            ex.getResponseHeaders().set("Cache-Control", "no-cache");
            ex.sendResponseHeaders(200, data.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(data);
            }
        }
    }

    // ───────────────────────── Utility ─────────────────────────

    private void sendJson(HttpExchange ex, int code, String body) throws IOException {
        byte[] bytes = body.getBytes();
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        ex.sendResponseHeaders(code, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    /** Minimal JSON value extractor. */
    static String extractJsonValue(String json, String key) {
        String pattern = "\"" + key + "\"";
        int idx = json.indexOf(pattern);
        if (idx < 0) return null;
        idx = json.indexOf(":", idx) + 1;
        while (idx < json.length() && json.charAt(idx) == ' ') idx++;
        if (idx >= json.length()) return null;
        if (json.charAt(idx) == '"') {
            int end = json.indexOf('"', idx + 1);
            return json.substring(idx + 1, end);
        }
        if (json.charAt(idx) == 'n') return null; // null
        int end = idx;
        while (end < json.length() && json.charAt(end) != ',' &&
               json.charAt(end) != '}' && json.charAt(end) != ']') end++;
        return json.substring(idx, end).trim();
    }

    /**
     * Parse the "tasks" array from the JSON body.
     * Returns list of [name, depsCommaSep, maxRetries, backoff, initialDelayMs, timeoutMs].
     * (Minimal parser to avoid external JSON library.)
     */
    private List<String[]> parseTaskArray(String json) {
        List<String[]> tasks = new ArrayList<>();
        int tasksIdx = json.indexOf("\"tasks\"");
        if (tasksIdx < 0) return tasks;

        int arrStart = json.indexOf('[', tasksIdx);
        int arrEnd   = findMatchingBracket(json, arrStart);
        String arr   = json.substring(arrStart + 1, arrEnd);

        // Split into individual task objects
        int depth = 0;
        int start = 0;
        for (int i = 0; i < arr.length(); i++) {
            char c = arr.charAt(i);
            if (c == '{') depth++;
            else if (c == '}') {
                depth--;
                if (depth == 0) {
                    String taskJson = arr.substring(start, i + 1).trim();
                    String tName   = extractJsonValue(taskJson, "name");
                    String deps    = extractDepsArray(taskJson);
                    String maxR    = extractJsonValue(taskJson, "maxRetries");
                    String bo      = extractJsonValue(taskJson, "backoff");
                    String initD   = extractJsonValue(taskJson, "initialDelayMs");
                    String timeout = extractJsonValue(taskJson, "timeoutMs");
                    tasks.add(new String[]{tName, deps, maxR, bo, initD, timeout});
                    start = i + 1;
                }
            }
        }
        return tasks;
    }

    /** Extract the "dependsOn" array as a comma-separated string. */
    private String extractDepsArray(String json) {
        int idx = json.indexOf("\"dependsOn\"");
        if (idx < 0) return null;
        int arrS = json.indexOf('[', idx);
        if (arrS < 0) return null;
        int arrE = json.indexOf(']', arrS);
        if (arrE < 0) return null;
        String inner = json.substring(arrS + 1, arrE).trim();
        return inner.isEmpty() ? null : inner.replaceAll("\\s+", "");
    }

    private int findMatchingBracket(String s, int openIdx) {
        int depth = 0;
        for (int i = openIdx; i < s.length(); i++) {
            if (s.charAt(i) == '[') depth++;
            else if (s.charAt(i) == ']') { depth--; if (depth == 0) return i; }
        }
        return s.length() - 1;
    }
}
