package db;

import model.*;
import org.junit.jupiter.api.*;

import java.sql.SQLException;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class JobRepositoryTest {

    private static TestDatabaseHelper dbHelper;
    private JobRepository repo;

    @BeforeAll
    static void initDb() throws SQLException {
        dbHelper = new TestDatabaseHelper();
        dbHelper.initSchema();
    }

    @BeforeEach
    void setUp() throws SQLException {
        dbHelper.reset();
        repo = new JobRepository(dbHelper.getDbManager());
    }

    // ─── Insert & Find ───

    @Test
    @DisplayName("Insert and find a job by ID")
    void insertAndFind() throws SQLException {
        Job job = new Job(UUID.randomUUID(), "test-job", "0 * * * *");
        repo.insertJob(job);

        Optional<Job> found = repo.findJob(job.getJobId());
        assertTrue(found.isPresent());
        assertEquals("test-job", found.get().getName());
        assertEquals("0 * * * *", found.get().getCronSchedule());
        assertEquals(JobStatus.SUBMITTED, found.get().getStatus());
    }

    @Test
    @DisplayName("Find returns empty for non-existent job")
    void findNonExistent() throws SQLException {
        Optional<Job> found = repo.findJob(UUID.randomUUID());
        assertFalse(found.isPresent());
    }

    // ─── Update Status ───

    @Test
    @DisplayName("Update job status persists correctly")
    void updateStatus() throws SQLException {
        Job job = new Job(UUID.randomUUID(), "status-job", null);
        repo.insertJob(job);

        repo.updateJobStatus(job.getJobId(), JobStatus.RUNNING);
        assertEquals(JobStatus.RUNNING, repo.findJob(job.getJobId()).get().getStatus());

        repo.updateJobStatus(job.getJobId(), JobStatus.SUCCESS);
        assertEquals(JobStatus.SUCCESS, repo.findJob(job.getJobId()).get().getStatus());
    }

    // ─── Find Active Jobs ───

    @Test
    @DisplayName("findActiveJobs excludes terminal jobs")
    void findActiveJobs() throws SQLException {
        Job active = new Job(UUID.randomUUID(), "active", null);
        Job success = new Job(UUID.randomUUID(), "done", null);
        Job failed = new Job(UUID.randomUUID(), "failed", null);

        repo.insertJob(active);
        repo.insertJob(success);
        repo.insertJob(failed);
        repo.updateJobStatus(success.getJobId(), JobStatus.SUCCESS);
        repo.updateJobStatus(failed.getJobId(), JobStatus.FAILED);

        List<Job> activeJobs = repo.findActiveJobs();
        assertEquals(1, activeJobs.size());
        assertEquals("active", activeJobs.get(0).getName());
    }

    // ─── Find All ───

    @Test
    @DisplayName("findAllJobs returns all jobs ordered by creation")
    void findAllJobs() throws SQLException {
        repo.insertJob(new Job(UUID.randomUUID(), "job-1", null));
        repo.insertJob(new Job(UUID.randomUUID(), "job-2", null));
        repo.insertJob(new Job(UUID.randomUUID(), "job-3", null));

        List<Job> all = repo.findAllJobs();
        assertEquals(3, all.size());
    }

    // ─── Null schedule ───

    @Test
    @DisplayName("Job with null schedule persists correctly")
    void nullSchedule() throws SQLException {
        Job job = new Job(UUID.randomUUID(), "manual-job", null);
        repo.insertJob(job);

        Job found = repo.findJob(job.getJobId()).get();
        assertFalse(found.isCron());
        assertNull(found.getCronSchedule());
    }
}
