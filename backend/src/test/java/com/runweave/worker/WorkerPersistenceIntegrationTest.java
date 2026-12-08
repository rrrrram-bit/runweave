package com.runweave.worker;

import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.*;
import com.runweave.job.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("worker")
class WorkerPersistenceIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("runweave.jwt.secret", () -> "0123456789abcdef0123456789abcdef");
    }

    @Autowired private WorkerRepository workerRepository;
    @Autowired private JobRepository jobRepository;
    @Autowired private JobExecutionRepository executionRepository;
    @Autowired private UserRepository userRepository;
    @Autowired private PlatformTransactionManager transactionManager;
    @Autowired private JdbcTemplate jdbcTemplate;

    private TransactionTemplate tx;

    @BeforeEach
    void cleanDb() {
        tx = new TransactionTemplate(transactionManager);
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM workers");
        jdbcTemplate.execute("DELETE FROM users");
    }

    @Test
    void persistsAndRetrievesWorkerAndStatusTransitions() {
        Worker worker = new Worker();
        worker.setId("node-1-worker-" + UUID.randomUUID());
        worker.setHostname("node-1");
        worker.setStatus(WorkerStatus.ACTIVE);
        worker.setMaxConcurrency(50);
        worker.setActiveJobs(0);
        worker.setVersion("1.0.0");
        workerRepository.save(worker);

        Worker loaded = workerRepository.findById(worker.getId()).orElseThrow();
        assertThat(loaded.getHostname()).isEqualTo("node-1");
        assertThat(loaded.getStatus()).isEqualTo(WorkerStatus.ACTIVE);
        assertThat(loaded.getMaxConcurrency()).isEqualTo(50);

        tx.executeWithoutResult(status -> {
            assertThat(workerRepository.incrementActiveJobs(worker.getId())).isEqualTo(1);
            assertThat(workerRepository.markDraining(worker.getId())).isEqualTo(1);
            assertThat(workerRepository.updateHeartbeat(worker.getId())).isEqualTo(1);
        });

        Worker drained = workerRepository.findById(worker.getId()).orElseThrow();
        assertThat(drained.getStatus()).isEqualTo(WorkerStatus.DRAINING);
        assertThat(drained.getActiveJobs()).isEqualTo(1);

        tx.executeWithoutResult(status -> {
            assertThat(workerRepository.markOffline(worker.getId())).isEqualTo(1);
            assertThat(workerRepository.decrementActiveJobs(worker.getId())).isEqualTo(1);
        });

        Worker offline = workerRepository.findById(worker.getId()).orElseThrow();
        assertThat(offline.getStatus()).isEqualTo(WorkerStatus.OFFLINE);
        assertThat(offline.getActiveJobs()).isZero();
    }

    @Test
    void lockByIdSerializesConcurrentWorkerRowUpdates() throws Exception {
        String workerId = "lock-worker-" + UUID.randomUUID();
        Worker worker = new Worker();
        worker.setId(workerId);
        worker.setHostname("host-a");
        worker.setStatus(WorkerStatus.ACTIVE);
        worker.setMaxConcurrency(10);
        workerRepository.save(worker);

        CountDownLatch tx1Locked = new CountDownLatch(1);
        CountDownLatch releaseTx1 = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);

        Future<?> f1 = pool.submit(() -> tx.executeWithoutResult(status -> {
            Worker locked = workerRepository.lockById(workerId).orElseThrow();
            assertThat(locked.getStatus()).isEqualTo(WorkerStatus.ACTIVE);
            tx1Locked.countDown();
            try {
                releaseTx1.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            workerRepository.markDraining(workerId);
        }));

        assertThat(tx1Locked.await(5, TimeUnit.SECONDS)).isTrue();

        Future<WorkerStatus> f2 = pool.submit(() -> tx.execute(status -> {
            Worker locked = workerRepository.lockById(workerId).orElseThrow();
            return locked.getStatus();
        }));

        // Give tx2 a moment to block on FOR UPDATE, then release tx1
        Thread.sleep(150);
        releaseTx1.countDown();

        f1.get(5, TimeUnit.SECONDS);
        WorkerStatus statusObservedByTx2 = f2.get(5, TimeUnit.SECONDS);
        pool.shutdown();

        assertThat(statusObservedByTx2).isEqualTo(WorkerStatus.DRAINING);
    }

    @Test
    void findNextAttemptNumberIncrementsMonotonicallyAndLockForClaimGuardsQueueState() {
        User user = new User();
        user.setEmail("persist-" + UUID.randomUUID() + "@runweave.io");
        user.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        user.setFullName("Persist Tester");
        user.setRole(Role.USER);
        user = userRepository.save(user);

        Worker worker = new Worker();
        worker.setId("worker-" + UUID.randomUUID());
        worker.setHostname("host-b");
        worker.setStatus(WorkerStatus.ACTIVE);
        worker.setMaxConcurrency(10);
        workerRepository.save(worker);

        Job job = new Job();
        job.setCreatedBy(user.getId());
        job.setName("Attempt Test Job");
        job.setJobType(JobType.DATA_SYNC);
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(JobStatus.QUEUED);
        job.setScheduleType(ScheduleType.IMMEDIATE);
        job.setPayload(Map.of("k", "v"));
        job = jobRepository.save(job);
        final UUID jobId = job.getId();

        assertThat(executionRepository.findNextAttemptNumber(jobId)).isEqualTo(1);

        tx.executeWithoutResult(status -> {
            Optional<Job> locked = jobRepository.lockForClaim(jobId);
            assertThat(locked).isPresent();
        });

        UUID exec1Id = UUID.randomUUID();
        JobExecution exec1 = new JobExecution();
        exec1.setId(exec1Id);
        exec1.setJobId(jobId);
        exec1.setWorkerId(worker.getId());
        exec1.setLeaseEpoch(1L);
        exec1.setAttemptNumber(executionRepository.findNextAttemptNumber(jobId));
        exec1.setStatus(ExecutionStatus.FAILED);
        executionRepository.save(exec1);

        assertThat(executionRepository.findNextAttemptNumber(jobId)).isEqualTo(2);

        // Once RUNNING (with matching JobExecution for deferred fk_jobs_active_execution), lockForClaim returns empty
        tx.executeWithoutResult(status -> {
            UUID exec2Id = UUID.randomUUID();
            jobRepository.claimJob(jobId, exec2Id, worker.getId(), UUID.randomUUID(), 60_000L);
            JobExecution exec2 = new JobExecution();
            exec2.setId(exec2Id);
            exec2.setJobId(jobId);
            exec2.setWorkerId(worker.getId());
            exec2.setLeaseEpoch(1L);
            exec2.setAttemptNumber(executionRepository.findNextAttemptNumber(jobId));
            exec2.setStatus(ExecutionStatus.RUNNING);
            executionRepository.save(exec2);

            assertThat(jobRepository.lockForClaim(jobId)).isEmpty();
            assertThat(jobRepository.findLeaseExpiresAtById(jobId)).isPresent();
        });
    }

    @Test
    void staleWorkerOfflineDoesNotClearActiveJobsWhileRunningExecutionExists() {
        User user = new User();
        user.setEmail("stale-" + UUID.randomUUID() + "@runweave.io");
        user.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        user.setFullName("Stale Tester");
        user.setRole(Role.USER);
        user = userRepository.save(user);

        Worker w = new Worker();
        w.setId("stale-worker-" + UUID.randomUUID());
        w.setHostname("host-c");
        w.setStatus(WorkerStatus.ACTIVE);
        w.setMaxConcurrency(10);
        w.setActiveJobs(1);
        w.setLastHeartbeatAt(Instant.now().minusSeconds(120));
        workerRepository.save(w);

        Job job = new Job();
        job.setCreatedBy(user.getId());
        job.setName("Running Job");
        job.setJobType(JobType.DATA_SYNC);
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(JobStatus.RUNNING);
        job.setScheduleType(ScheduleType.IMMEDIATE);
        job.setPayload(Map.of());
        job = jobRepository.save(job);

        UUID execId = UUID.randomUUID();
        JobExecution exec = new JobExecution();
        exec.setId(execId);
        exec.setJobId(job.getId());
        exec.setWorkerId(w.getId());
        exec.setLeaseEpoch(1L);
        exec.setAttemptNumber(1);
        exec.setStatus(ExecutionStatus.RUNNING);
        executionRepository.save(exec);

        tx.executeWithoutResult(status -> {
            assertThat(workerRepository.markStaleWorkersOffline(Instant.now().minusSeconds(30))).isEqualTo(1);
            // RUNNING execution still exists -> active_jobs must NOT be reset yet
            assertThat(workerRepository.resetOrphanedActiveJobs()).isZero();
        });

        Worker afterOffline = workerRepository.findById(w.getId()).orElseThrow();
        assertThat(afterOffline.getStatus()).isEqualTo(WorkerStatus.OFFLINE);
        assertThat(afterOffline.getActiveJobs()).isEqualTo(1);

        // Once execution finishes, orphaned active_jobs resets cleanly
        exec.setStatus(ExecutionStatus.TIMED_OUT);
        executionRepository.save(exec);
        tx.executeWithoutResult(status ->
                assertThat(workerRepository.resetOrphanedActiveJobs()).isEqualTo(1));

        assertThat(workerRepository.findById(w.getId()).orElseThrow().getActiveJobs()).isZero();
    }
}

