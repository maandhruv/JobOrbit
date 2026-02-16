package config;

import java.io.FileInputStream;
import java.io.IOException;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * Central configuration loaded from application.properties
 * or environment variables (env vars take precedence).
 */
public class AppConfig {

    private static final Logger LOG = Logger.getLogger(AppConfig.class.getName());
    private final Properties props = new Properties();

    public AppConfig() {
        // 1. Try to load from file
        try (FileInputStream fis = new FileInputStream("application.properties")) {
            props.load(fis);
            LOG.info("Loaded application.properties");
        } catch (IOException e) {
            LOG.info("No application.properties found — using defaults / env vars");
        }
    }

    /** Get config value.  Priority: env var → property file → default. */
    public String get(String key, String defaultVal) {
        // Convert dot notation to env var style:  db.url → DB_URL
        String envKey = key.toUpperCase().replace('.', '_');
        String env = System.getenv(envKey);
        if (env != null) return env;
        return props.getProperty(key, defaultVal);
    }

    public int getInt(String key, int defaultVal) {
        String v = get(key, null);
        return v != null ? Integer.parseInt(v) : defaultVal;
    }

    public long getLong(String key, long defaultVal) {
        String v = get(key, null);
        return v != null ? Long.parseLong(v) : defaultVal;
    }

    // ─── Convenience accessors ───

    public String dbUrl()                  { return get("db.url", "jdbc:postgresql://localhost:5432/jobscheduler"); }
    public String dbUser()                 { return get("db.user", "postgres"); }
    public String dbPassword()             { return get("db.password", "postgres"); }

    public String zkConnectString()        { return get("zk.connect", "localhost:2181"); }
    public int    zkSessionTimeout()       { return getInt("zk.session.timeout", 5000); }

    public int    schedulerPort()          { return getInt("scheduler.port", 8080); }
    public int    schedulerTickMs()        { return getInt("scheduler.tick.ms", 2000); }
    public int    heartbeatTimeoutSec()    { return getInt("heartbeat.timeout.seconds", 30); }

    public String mode()                   { return get("mode", "scheduler"); } // "scheduler" or "worker"
    public String workerId()               { return get("worker.id", "worker-" + ProcessHandle.current().pid()); }
    public String workerHost()             { return get("worker.host", "localhost"); }
    public int    workerPort()             { return getInt("worker.port", 9090); }
    public int    workerMaxTasks()         { return getInt("worker.max.tasks", 4); }
    public String schedulerUrl()           { return get("scheduler.url", "http://localhost:8080"); }

    // ─── Rate limiting ───

    public boolean rateLimitEnabled()      { return Boolean.parseBoolean(get("ratelimit.enabled", "true")); }
    public double  rateLimitGlobalRate()   { return Double.parseDouble(get("ratelimit.global.rate", "200")); }
    public long    rateLimitGlobalBurst()  { return getLong("ratelimit.global.burst", 400); }
    public double  rateLimitClientRate()   { return Double.parseDouble(get("ratelimit.per.client.rate", "20")); }
    public long    rateLimitClientBurst()  { return getLong("ratelimit.per.client.burst", 40); }
}
