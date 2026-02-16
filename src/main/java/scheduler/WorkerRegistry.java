package scheduler;

import db.DatabaseManager;

import java.net.URI;
import java.net.http.*;
import java.sql.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Keeps track of live worker nodes.
 * Workers register via REST; their heartbeats are persisted in the DB.
 * The scheduler queries this registry to pick assignment targets.
 */
public class WorkerRegistry {

    private static final Logger LOG = Logger.getLogger(WorkerRegistry.class.getName());
    private final DatabaseManager dbManager;
    private final HttpClient httpClient;

    /** In-memory cache: workerId → "host:port" */
    private final Map<String, String> workers = new ConcurrentHashMap<>();

    public WorkerRegistry(DatabaseManager dbManager) {
        this.dbManager = dbManager;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .build();
    }

    // ───────── Registration ─────────

    public void registerWorker(String workerId, String host, int port) throws SQLException {
        String sql = """
            INSERT INTO workers (worker_id, host, port, status, last_heartbeat, registered_at)
            VALUES (?, ?, ?, 'ACTIVE', NOW(), NOW())
            ON CONFLICT (worker_id) DO UPDATE
                SET host = EXCLUDED.host, port = EXCLUDED.port,
                    status = 'ACTIVE', last_heartbeat = NOW()
            """;
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, workerId);
            ps.setString(2, host);
            ps.setInt(3, port);
            ps.executeUpdate();
        }
        workers.put(workerId, host + ":" + port);
        LOG.info("Worker registered: " + workerId + " @ " + host + ":" + port);
    }

    public void deregisterWorker(String workerId) throws SQLException {
        String sql = "UPDATE workers SET status = 'INACTIVE' WHERE worker_id = ?";
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, workerId);
            ps.executeUpdate();
        }
        workers.remove(workerId);
        LOG.info("Worker deregistered: " + workerId);
    }

    public void workerHeartbeat(String workerId) throws SQLException {
        String sql = "UPDATE workers SET last_heartbeat = NOW() WHERE worker_id = ?";
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, workerId);
            ps.executeUpdate();
        }
    }

    // ───────── Queries ─────────

    /** Return IDs of active workers (heartbeat within last 60s). */
    public List<String> getActiveWorkerIds() {
        try {
            String sql = "SELECT worker_id, host, port FROM workers " +
                         "WHERE status = 'ACTIVE' AND last_heartbeat > NOW() - INTERVAL '60 seconds'";
            List<String> ids = new ArrayList<>();
            try (Connection c = dbManager.getConnection();
                 PreparedStatement ps = c.prepareStatement(sql);
                 ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String id = rs.getString("worker_id");
                    workers.put(id, rs.getString("host") + ":" + rs.getInt("port"));
                    ids.add(id);
                }
            }
            return ids;
        } catch (SQLException e) {
            LOG.log(Level.SEVERE, "Failed to list workers", e);
            return new ArrayList<>(workers.keySet());
        }
    }

    /** Return detailed info for ALL workers (active + inactive) for the dashboard. */
    public List<Map<String, String>> getAllWorkers() throws SQLException {
        String sql = "SELECT worker_id, host, port, status, last_heartbeat, registered_at FROM workers ORDER BY registered_at DESC";
        List<Map<String, String>> result = new ArrayList<>();
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Map<String, String> w = new LinkedHashMap<>();
                w.put("workerId", rs.getString("worker_id"));
                w.put("host", rs.getString("host"));
                w.put("port", String.valueOf(rs.getInt("port")));
                w.put("status", rs.getString("status"));
                Timestamp hb = rs.getTimestamp("last_heartbeat");
                w.put("lastHeartbeat", hb != null ? hb.toInstant().toString() : "");
                Timestamp reg = rs.getTimestamp("registered_at");
                w.put("registeredAt", reg != null ? reg.toInstant().toString() : "");
                result.add(w);
            }
        }
        return result;
    }

    // ───────── Worker Communication ─────────

    /** Notify a worker that it has a new task to execute (fire-and-forget). */
    public void notifyWorker(String workerId, UUID taskId) {
        String addr = workers.get(workerId);
        if (addr == null) {
            LOG.warning("Unknown worker address for " + workerId);
            return;
        }

        String url = "http://" + addr + "/execute";
        String body = "{\"taskId\":\"" + taskId + "\"}";

        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .timeout(Duration.ofSeconds(5))
                .build();

        httpClient.sendAsync(req, HttpResponse.BodyHandlers.ofString())
                .thenAccept(resp -> {
                    if (resp.statusCode() != 200) {
                        LOG.warning("Worker " + workerId + " responded " + resp.statusCode());
                    }
                })
                .exceptionally(ex -> {
                    LOG.warning("Failed to notify worker " + workerId + ": " + ex.getMessage());
                    return null;
                });
    }
}
