package db;

import model.*;
import org.junit.jupiter.api.*;

import java.sql.*;
import java.time.Instant;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for the DeadLetterRepository.
 */
class DeadLetterRepositoryTest {

    private static TestDatabaseHelper dbHelper;
    private DeadLetterRepository dlqRepo;
    private JobRepository jobRepo;
    private UUID jobId;

    @BeforeAll
    static void initDb() throws SQLException {
        dbHelper = new TestDatabaseHelper();
        dbHelper.initSchema();
    }

    @BeforeEach
    void setUp() throws SQLException {
        dbHelper.reset();
        dlqRepo = new DeadLetterRepository(dbHelper.getDbManager());
        jobRepo = new JobRepository(dbHelper.getDbManager());

        jobId = UUID.randomUUID();
        jobRepo.insertJob(new Job(jobId, "test-job", null));
    }

    @Test
    @DisplayName("Insert and retrieve DLQ entry")
    void insertAndFind() throws SQLException {
        UUID taskId = UUID.randomUUID();
        Instant now = Instant.now();

        dlqRepo.insertDeadLetter(taskId, jobId, "failed-task", "test-job",
                "RETRIES_EXHAUSTED", 3, 3, "EXPONENTIAL", 0, "worker-1", now);

        List<Map<String, Object>> entries = dlqRepo.findAll();
        assertEquals(1, entries.size());

        Map<String, Object> e = entries.get(0);
        assertEquals(taskId.toString(), e.get("taskId"));
        assertEquals(jobId.toString(), e.get("jobId"));
        assertEquals("failed-task", e.get("taskName"));
        assertEquals("test-job", e.get("jobName"));
        assertEquals("RETRIES_EXHAUSTED", e.get("failureReason"));
        assertEquals(3, e.get("retryCount"));
        assertEquals(3, e.get("maxRetries"));
        assertEquals("EXPONENTIAL", e.get("backoff"));
        assertEquals(0L, e.get("timeoutMs"));
        assertEquals("worker-1", e.get("lastWorker"));
        assertNotNull(e.get("deadAt"));
    }

    @Test
    @DisplayName("Insert DLQ entry with TIMEOUT reason")
    void insertWithTimeout() throws SQLException {
        UUID taskId = UUID.randomUUID();

        dlqRepo.insertDeadLetter(taskId, jobId, "timed-out-task", "test-job",
                "TIMEOUT", 2, 3, "FIXED", 30000, "worker-2", null);

        List<Map<String, Object>> entries = dlqRepo.findAll();
        assertEquals(1, entries.size());
        assertEquals("TIMEOUT", entries.get(0).get("failureReason"));
        assertEquals(30000L, entries.get(0).get("timeoutMs"));
    }

    @Test
    @DisplayName("findByJob filters correctly")
    void findByJob() throws SQLException {
        UUID job2 = UUID.randomUUID();
        jobRepo.insertJob(new Job(job2, "other-job", null));

        dlqRepo.insertDeadLetter(UUID.randomUUID(), jobId, "t1", "test-job",
                "RETRIES_EXHAUSTED", 3, 3, "FIXED", 0, null, null);
        dlqRepo.insertDeadLetter(UUID.randomUUID(), job2, "t2", "other-job",
                "TIMEOUT", 1, 1, "FIXED", 5000, null, null);
        dlqRepo.insertDeadLetter(UUID.randomUUID(), jobId, "t3", "test-job",
                "RETRIES_EXHAUSTED", 3, 3, "FIXED", 0, null, null);

        List<Map<String, Object>> job1Entries = dlqRepo.findByJob(jobId);
        assertEquals(2, job1Entries.size());

        List<Map<String, Object>> job2Entries = dlqRepo.findByJob(job2);
        assertEquals(1, job2Entries.size());
        assertEquals("t2", job2Entries.get(0).get("taskName"));
    }

    @Test
    @DisplayName("findById returns correct entry")
    void findById() throws SQLException {
        UUID taskId = UUID.randomUUID();
        dlqRepo.insertDeadLetter(taskId, jobId, "lookup-me", "test-job",
                "RETRIES_EXHAUSTED", 3, 3, "EXPONENTIAL", 0, null, null);

        List<Map<String, Object>> all = dlqRepo.findAll();
        String dlqIdStr = (String) all.get(0).get("dlqId");
        UUID dlqId = UUID.fromString(dlqIdStr);

        Optional<Map<String, Object>> found = dlqRepo.findById(dlqId);
        assertTrue(found.isPresent());
        assertEquals("lookup-me", found.get().get("taskName"));
    }

    @Test
    @DisplayName("findById returns empty for unknown ID")
    void findByIdMissing() throws SQLException {
        Optional<Map<String, Object>> found = dlqRepo.findById(UUID.randomUUID());
        assertTrue(found.isEmpty());
    }

    @Test
    @DisplayName("count returns correct count")
    void count() throws SQLException {
        assertEquals(0, dlqRepo.count());

        dlqRepo.insertDeadLetter(UUID.randomUUID(), jobId, "t1", null,
                "RETRIES_EXHAUSTED", 1, 1, "FIXED", 0, null, null);
        dlqRepo.insertDeadLetter(UUID.randomUUID(), jobId, "t2", null,
                "TIMEOUT", 2, 2, "FIXED", 0, null, null);

        assertEquals(2, dlqRepo.count());
    }

    @Test
    @DisplayName("Empty DLQ returns empty list")
    void emptyDlq() throws SQLException {
        assertTrue(dlqRepo.findAll().isEmpty());
        assertTrue(dlqRepo.findByJob(jobId).isEmpty());
    }
}
