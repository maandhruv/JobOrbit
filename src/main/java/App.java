import api.RateLimiter;
import api.RestApiServer;
import config.AppConfig;
import db.*;
import election.LeaderElection;
import scheduler.*;
import worker.*;

import java.util.logging.Logger;

/**
 * ╔═══════════════════════════════════════════════════════════════╗
 * ║          DISTRIBUTED  JOB  SCHEDULER  —  ENTRY POINT         ║
 * ╠═══════════════════════════════════════════════════════════════╣
 * ║                                                               ║
 * ║   Modes:                                                      ║
 * ║     • scheduler  — runs the scheduler service + REST API      ║
 * ║                    participates in ZooKeeper leader election   ║
 * ║     • worker     — runs a worker node                         ║
 * ║                                                               ║
 * ║   Architecture:                                               ║
 * ║     REST Client ──► Scheduler (leader elected via ZK)         ║
 * ║                          │                                    ║
 * ║                     Metadata Store (Postgres)                 ║
 * ║                          │                                    ║
 * ║                     Worker Pool (N nodes)                     ║
 * ║                                                               ║
 * ╚═══════════════════════════════════════════════════════════════╝
 */
public class App {

    private static final Logger LOG = Logger.getLogger(App.class.getName());

    public static void main(String[] args) throws Exception {

        AppConfig config = new AppConfig();
        String mode = config.mode();

        LOG.info("Starting distributed-job-scheduler in mode: " + mode);

        switch (mode) {
            case "scheduler" -> startScheduler(config);
            case "worker"    -> startWorker(config);
            default          -> {
                System.err.println("Unknown mode: " + mode);
                System.err.println("Set MODE=scheduler or MODE=worker");
                System.exit(1);
            }
        }
    }

    // ───────── Scheduler Mode ─────────

    private static void startScheduler(AppConfig config) throws Exception {

        // 1. Database
        DatabaseManager db = new DatabaseManager(
                config.dbUrl(), config.dbUser(), config.dbPassword());
        db.initSchema();

        JobRepository  jobRepo  = new JobRepository(db);
        TaskRepository taskRepo = new TaskRepository(db);
        WorkerRegistry registry = new WorkerRegistry(db);
        DeadLetterRepository dlqRepo = new DeadLetterRepository(db);

        // 2. Scheduler service
        SchedulerService scheduler = new SchedulerService(
                jobRepo, taskRepo, registry, dlqRepo,
                config.heartbeatTimeoutSec(),
                config.schedulerTickMs());

        // 3. Rate limiter
        RateLimiter rateLimiter = new RateLimiter(
                config.rateLimitEnabled(),
                config.rateLimitGlobalRate(),
                config.rateLimitGlobalBurst(),
                config.rateLimitClientRate(),
                config.rateLimitClientBurst());

        // 4. REST API
        RestApiServer api = new RestApiServer(
                config.schedulerPort(), scheduler, jobRepo, taskRepo, registry, dlqRepo, rateLimiter);
        api.start();

        // 5. Leader election via ZooKeeper
        LeaderElection election = new LeaderElection(
                config.zkConnectString(),
                config.zkSessionTimeout(),
                new LeaderElection.LeaderCallback() {
                    @Override
                    public void onElectedLeader() {
                        LOG.info("=== Elected LEADER — starting scheduler loop ===");
                        scheduler.recoverState();
                        scheduler.start();
                    }

                    @Override
                    public void onRevokedLeadership() {
                        LOG.info("=== Lost leadership — stopping scheduler loop ===");
                        scheduler.stop();
                    }
                });
        election.volunteer();

        // 5. Shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Shutting down scheduler...");
            scheduler.stop();
            api.stop();
            election.resign();
        }));

        LOG.info("Scheduler node ready. REST API on port " + config.schedulerPort());

        // Block main thread
        Thread.currentThread().join();
    }

    // ───────── Worker Mode ─────────

    private static void startWorker(AppConfig config) throws Exception {

        WorkerNode worker = new WorkerNode(
                config.workerId(),
                config.workerHost(),
                config.workerPort(),
                config.schedulerUrl(),
                config.workerMaxTasks());

        WorkerServer server = new WorkerServer(worker);
        server.start();
        worker.start();

        // Shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Shutting down worker...");
            worker.stop();
            server.stop();
        }));

        LOG.info("Worker " + config.workerId() + " ready on port " + config.workerPort());

        // Block main thread
        Thread.currentThread().join();
    }
}
