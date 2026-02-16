package db;

import model.*;

import java.sql.*;
import java.time.Instant;
import java.util.*;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Repository for Job CRUD + bulk task operations.
 * DB is the single source of truth.
 */
public class JobRepository {

    private static final Logger LOG = Logger.getLogger(JobRepository.class.getName());
    private final DatabaseManager dbManager;

    public JobRepository(DatabaseManager dbManager) {
        this.dbManager = dbManager;
    }

    // ───────── Job CRUD ─────────

    /** Persist a brand-new job (without tasks — call TaskRepository for those). */
    public void insertJob(Job job) throws SQLException {
        String sql = "INSERT INTO jobs (job_id, name, schedule, status, created_at) " +
                     "VALUES (?, ?, ?, ?, ?)";
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, job.getJobId());
            ps.setString(2, job.getName());
            ps.setString(3, job.getCronSchedule());
            ps.setString(4, job.getStatus().name());
            ps.setTimestamp(5, Timestamp.from(job.getCreatedAt()));
            ps.executeUpdate();
        }
    }

    /** Update job status. */
    public void updateJobStatus(UUID jobId, JobStatus status) throws SQLException {
        String sql = "UPDATE jobs SET status = ? WHERE job_id = ?";
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, status.name());
            ps.setObject(2, jobId);
            ps.executeUpdate();
        }
    }

    /** Load a job (without tasks — see loadFullJob). */
    public Optional<Job> findJob(UUID jobId) throws SQLException {
        String sql = "SELECT * FROM jobs WHERE job_id = ?";
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, jobId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) return Optional.of(mapJob(rs));
                return Optional.empty();
            }
        }
    }

    /** Load all non-terminal jobs. Used during scheduler recovery. */
    public List<Job> findActiveJobs() throws SQLException {
        String sql = "SELECT * FROM jobs WHERE status NOT IN ('SUCCESS', 'FAILED')";
        List<Job> jobs = new ArrayList<>();
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                jobs.add(mapJob(rs));
            }
        }
        return jobs;
    }

    /** List all jobs. */
    public List<Job> findAllJobs() throws SQLException {
        String sql = "SELECT * FROM jobs ORDER BY created_at DESC";
        List<Job> jobs = new ArrayList<>();
        try (Connection c = dbManager.getConnection();
             PreparedStatement ps = c.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                jobs.add(mapJob(rs));
            }
        }
        return jobs;
    }

    private Job mapJob(ResultSet rs) throws SQLException {
        UUID id = rs.getObject("job_id", UUID.class);
        String name = rs.getString("name");
        String cron = rs.getString("schedule");
        Job job = new Job(id, name, cron);
        job.setStatus(JobStatus.valueOf(rs.getString("status")));
        return job;
    }
}
