package worker;

import com.sun.net.httpserver.*;
import java.io.*;
import java.net.InetSocketAddress;
import java.util.UUID;
import java.util.logging.Logger;

/**
 * Lightweight HTTP server running on each worker node.
 * Receives task assignments from the scheduler.
 *
 * Endpoints:
 *   POST /execute        — scheduler asks worker to execute a task
 *   GET  /health         — health check
 *   GET  /status         — current worker status
 */
public class WorkerServer {

    private static final Logger LOG = Logger.getLogger(WorkerServer.class.getName());

    private final WorkerNode worker;
    private final HttpServer server;

    public WorkerServer(WorkerNode worker) throws IOException {
        this.worker = worker;
        this.server = HttpServer.create(
                new InetSocketAddress(worker.getHost(), worker.getPort()), 0);

        server.createContext("/execute", this::handleExecute);
        server.createContext("/health",  this::handleHealth);
        server.createContext("/status",  this::handleStatus);
    }

    public void start() {
        server.start();
        LOG.info("Worker HTTP server listening on " + worker.getHost() + ":" + worker.getPort());
    }

    public void stop() {
        server.stop(1);
    }

    // ─── Handlers ───

    private void handleExecute(HttpExchange exchange) throws IOException {
        if (!"POST".equals(exchange.getRequestMethod())) {
            sendResponse(exchange, 405, "{\"error\":\"Method not allowed\"}");
            return;
        }
        String body = new String(exchange.getRequestBody().readAllBytes());
        // Parse taskId from JSON (minimal parsing)
        String taskIdStr = extractJsonValue(body, "taskId");
        if (taskIdStr == null) {
            sendResponse(exchange, 400, "{\"error\":\"Missing taskId\"}");
            return;
        }

        UUID taskId = UUID.fromString(taskIdStr);
        worker.executeTask(taskId);
        sendResponse(exchange, 200, "{\"status\":\"accepted\",\"taskId\":\"" + taskId + "\"}");
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        sendResponse(exchange, 200, "{\"status\":\"healthy\",\"workerId\":\"" +
                worker.getWorkerId() + "\"}");
    }

    private void handleStatus(HttpExchange exchange) throws IOException {
        String json = "{\"workerId\":\"" + worker.getWorkerId() + "\"," +
                      "\"running\":" + worker.isRunning() + "," +
                      "\"activeTasks\":" + worker.activeTasks() + "}";
        sendResponse(exchange, 200, json);
    }

    // ─── Utility ───

    private void sendResponse(HttpExchange exchange, int code, String body) throws IOException {
        byte[] bytes = body.getBytes();
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(code, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    /** Quick-and-dirty JSON value extractor (avoids external dependency). */
    static String extractJsonValue(String json, String key) {
        String pattern = "\"" + key + "\"";
        int idx = json.indexOf(pattern);
        if (idx < 0) return null;
        idx = json.indexOf(":", idx) + 1;
        // skip whitespace
        while (idx < json.length() && json.charAt(idx) == ' ') idx++;
        if (idx >= json.length()) return null;
        if (json.charAt(idx) == '"') {
            int end = json.indexOf('"', idx + 1);
            return json.substring(idx + 1, end);
        }
        // numeric or boolean
        int end = idx;
        while (end < json.length() && json.charAt(end) != ',' && json.charAt(end) != '}') end++;
        return json.substring(idx, end).trim();
    }
}
