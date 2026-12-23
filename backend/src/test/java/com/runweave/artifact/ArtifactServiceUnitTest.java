package com.runweave.artifact;

import com.runweave.auth.AuthenticatedUser;
import com.runweave.common.domain.ArtifactStatus;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.Role;
import com.runweave.common.exception.ForbiddenException;
import com.runweave.common.exception.ResourceNotFoundException;
import com.runweave.job.Job;
import com.runweave.job.JobExecution;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobRepository;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ArtifactServiceUnitTest {

    @TempDir
    Path tempDir;

    @TempDir
    Path outsideDir;

    private ArtifactRepository artifactRepository;
    private JobRepository jobRepository;
    private JobExecutionRepository jobExecutionRepository;
    private ArtifactStorageProperties properties;
    private ArtifactService artifactService;

    @BeforeEach
    void setUp() {
        artifactRepository = mock(ArtifactRepository.class);
        jobRepository = mock(JobRepository.class);
        jobExecutionRepository = mock(JobExecutionRepository.class);
        properties = new ArtifactStorageProperties(
                tempDir.toString(), Duration.ofHours(1), Duration.ofHours(24),
                Duration.ofDays(30), Duration.ofMinutes(5), 300_000L, 100);
        artifactService = new ArtifactService(
                artifactRepository, jobRepository, jobExecutionRepository, properties);
    }

    @Test
    void stageArtifactWritesUniqueKeyComputesSha256AndStoresStagedRecord() throws Exception {
        UUID jobId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();
        byte[] content = "report,col\n1,2\n".getBytes(StandardCharsets.UTF_8);
        String expectedHash = HexFormat.of()
                .formatHex(MessageDigest.getInstance("SHA-256").digest(content));

        when(artifactRepository.saveAndFlush(any(Artifact.class)))
                .thenAnswer(inv -> inv.getArgument(0));

        Artifact first = artifactService.stageArtifact(
                jobId, executionId, "daily report.csv", "text/csv", "csv", content);
        Artifact second = artifactService.stageArtifact(
                jobId, executionId, "daily report.csv", "text/csv", "csv", content);

        assertThat(first.getJobId()).isEqualTo(jobId);
        assertThat(first.getExecutionId()).isEqualTo(executionId);
        assertThat(first.getFilename()).isEqualTo("daily-report.csv");
        assertThat(first.getStorageKey())
                .matches(jobId + "/" + executionId + "/[0-9a-f-]+/daily-report\\.csv");
        assertThat(second.getStorageKey()).isNotEqualTo(first.getStorageKey());
        assertThat(first.getContentType()).isEqualTo("text/csv");
        assertThat(first.getFormat()).isEqualTo("CSV");
        assertThat(first.getFileSize()).isEqualTo(content.length);
        assertThat(first.getSha256Checksum()).isEqualTo(expectedHash);
        assertThat(first.getStatus()).isEqualTo(ArtifactStatus.STAGED);

        assertThat(Files.readAllBytes(tempDir.resolve(first.getStorageKey()))).isEqualTo(content);
        assertThat(Files.readAllBytes(tempDir.resolve(second.getStorageKey()))).isEqualTo(content);
    }

    @Test
    void stageArtifactDeletesOnlyOwnFileWhenPersistenceFails() throws Exception {
        UUID jobId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();
        byte[] winnerContent = "winner".getBytes(StandardCharsets.UTF_8);
        byte[] loserContent = "loser".getBytes(StandardCharsets.UTF_8);

        when(artifactRepository.saveAndFlush(any(Artifact.class)))
                .thenAnswer(inv -> inv.getArgument(0))
                .thenThrow(new IllegalStateException("Duplicate execution"));

        Artifact winner = artifactService.stageArtifact(
                jobId, executionId, "report.pdf", "application/pdf", "PDF", winnerContent);

        assertThatThrownBy(() -> artifactService.stageArtifact(
                jobId, executionId, "report.pdf", "application/pdf", "PDF", loserContent))
                .isInstanceOf(IllegalStateException.class);

        // Winner's file and bytes must remain intact
        Path winnerPath = tempDir.resolve(winner.getStorageKey());
        assertThat(Files.readAllBytes(winnerPath)).isEqualTo(winnerContent);
        try (var stream = Files.list(tempDir.resolve(jobId + "/" + executionId))) {
            assertThat(stream.count()).isEqualTo(1);
        }
    }

    @Test
    void rejectsPathTraversalAndSymlinkTraversal() throws Exception {
        assertThatThrownBy(() -> ArtifactService.sanitizeFilename("../secret.pdf"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ArtifactService.sanitizeFilename("dir/report.pdf"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ArtifactService.sanitizeFilename("dir\\report.pdf"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ArtifactService.sanitizeFilename("bad\0name.pdf"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> artifactService.resolveStoragePath("../../etc/passwd"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> artifactService.resolveStoragePath("/etc/passwd"))
                .isInstanceOf(IllegalArgumentException.class);

        Path secretFile = outsideDir.resolve("secret.txt");
        Files.writeString(secretFile, "top-secret");

        // File symlink inside storage root pointing outside
        Path symlinkDir = tempDir.resolve("j1/e1/s1");
        Files.createDirectories(symlinkDir);
        Files.createSymbolicLink(symlinkDir.resolve("escape.pdf"), secretFile);
        assertThatThrownBy(() -> artifactService.resolveStoragePath("j1/e1/s1/escape.pdf"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Symbolic links");

        // Directory symlink inside storage root pointing outside
        Files.createSymbolicLink(tempDir.resolve("linked-dir"), outsideDir);
        assertThatThrownBy(() -> artifactService.resolveStoragePath("linked-dir/secret.txt"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Symbolic links");
    }

    @Test
    void rejectsSymlinkInAncestorOfConfiguredStorageRootBeforeDirectoryCreation() throws Exception {
        Path outsideTarget = outsideDir.resolve("target-parent");
        Files.createDirectories(outsideTarget);
        Path ancestorSymlink = tempDir.resolve("ancestor-symlink");
        Files.createSymbolicLink(ancestorSymlink, outsideTarget);

        Path symlinkedStorageRoot = ancestorSymlink.resolve("nested/artifacts-root");
        ArtifactStorageProperties symlinkProps = new ArtifactStorageProperties(
                symlinkedStorageRoot.toString(), Duration.ofHours(1), Duration.ofHours(24), 300_000L);
        ArtifactService symlinkService = new ArtifactService(artifactRepository, jobRepository, symlinkProps);

        assertThatThrownBy(() -> symlinkService.resolveStoragePathForWrite("j1/e1/s1/report.pdf"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Symbolic links");
        assertThat(Files.exists(outsideTarget.resolve("nested"))).isFalse();

        assertThatThrownBy(() -> symlinkService.stageArtifact(
                UUID.randomUUID(), UUID.randomUUID(), "report.pdf", "application/pdf", "PDF",
                "payload".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Symbolic links");
        verify(artifactRepository, never()).saveAndFlush(any());

        // Even if the nested target directory already exists behind the symlink ancestor, reject it
        Files.createDirectories(outsideTarget.resolve("nested/artifacts-root"));
        assertThatThrownBy(() -> symlinkService.resolveStoragePathForWrite("j1/e1/s1/report.pdf"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Symbolic links");
    }

    @Test
    void writeFileAtomicallyFailsOnTargetCollisionWithoutOverwritingAndDeletesTempFile() throws Exception {
        Path target = artifactService.resolveStoragePathForWrite("j1/e1/s1/report.csv");
        byte[] original = "original-content".getBytes(StandardCharsets.UTF_8);
        byte[] replacement = "overwrite-attempt".getBytes(StandardCharsets.UTF_8);
        Files.write(target, original);

        assertThatThrownBy(() -> artifactService.writeFileAtomically(target, replacement))
                .isInstanceOf(UncheckedIOException.class)
                .hasCauseInstanceOf(FileAlreadyExistsException.class);

        assertThat(Files.readAllBytes(target)).isEqualTo(original);
        try (var entries = Files.list(target.getParent())) {
            List<String> filenames = entries.map(p -> p.getFileName().toString()).toList();
            assertThat(filenames).containsExactly("report.csv");
        }
    }

    @Test
    void downloadDerivesOwnershipFromJobCreatedByAndIgnoresPayloadOwner() throws Exception {
        UUID ownerId = UUID.randomUUID();
        UUID otherUserId = UUID.randomUUID();
        UUID adminId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();
        UUID artifactId = UUID.randomUUID();

        String storageKey = jobId + "/" + executionId + "/" + UUID.randomUUID() + "/summary.json";
        Path file = tempDir.resolve(storageKey);
        Files.createDirectories(file.getParent());
        Files.writeString(file, "{\"ok\":true}", StandardCharsets.UTF_8);

        Artifact ready = new Artifact();
        ready.setJobId(jobId);
        ready.setExecutionId(executionId);
        ready.setFilename("summary.json");
        ready.setStorageKey(storageKey);
        ready.setContentType("application/json");
        ready.setFormat("JSON");
        ready.setFileSize(11);
        ready.setSha256Checksum("a".repeat(64));
        ready.setStatus(ArtifactStatus.READY);

        Job job = new Job();
        job.setCreatedBy(ownerId);
        job.setPayload(Map.of("ownerId", otherUserId.toString(), "createdBy", otherUserId.toString()));

        when(artifactRepository.findByIdAndStatus(artifactId, ArtifactStatus.READY))
                .thenReturn(Optional.of(ready));
        when(jobRepository.findById(jobId)).thenReturn(Optional.of(job));

        AuthenticatedUser owner = new AuthenticatedUser(ownerId, "owner@runweave.io", Role.USER);
        AuthenticatedUser other = new AuthenticatedUser(otherUserId, "other@runweave.io", Role.USER);
        AuthenticatedUser admin = new AuthenticatedUser(adminId, "admin@runweave.io", Role.ADMIN);

        assertThat(artifactService.getDownloadableArtifact(owner, artifactId).resource().exists()).isTrue();
        assertThat(artifactService.getDownloadableArtifact(admin, artifactId).resource().exists()).isTrue();
        assertThatThrownBy(() -> artifactService.getDownloadableArtifact(other, artifactId))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void stagedArtifactIsNotExposedForDownload() {
        UUID artifactId = UUID.randomUUID();
        when(artifactRepository.findByIdAndStatus(artifactId, ArtifactStatus.READY))
                .thenReturn(Optional.empty());

        AuthenticatedUser admin = new AuthenticatedUser(UUID.randomUUID(), "admin@runweave.io", Role.ADMIN);
        assertThatThrownBy(() -> artifactService.getDownloadableArtifact(admin, artifactId))
                .isInstanceOf(ResourceNotFoundException.class);
    }

    @Test
    void cleanupClaimsAsDeletingRetainsRecoverableRowOnIoErrorAndSkipsConcurrentlyPromotedRows() throws Exception {
        UUID jobId1 = UUID.randomUUID();
        UUID execId1 = UUID.randomUUID();
        UUID idFailThenSucceed = UUID.randomUUID();
        UUID jobId2 = UUID.randomUUID();
        UUID execId2 = UUID.randomUUID();
        UUID idConcurrentlyPromoted = UUID.randomUUID();
        Path file1 = tempDir.resolve("j1/e1/s1/abandoned.pdf");
        Path file2 = tempDir.resolve("j2/e2/s2/promoted.pdf");
        Files.createDirectories(file1.getParent());
        Files.createDirectories(file2.getParent());
        Files.writeString(file1, "staged");
        Files.writeString(file2, "promoted");

        Artifact a1 = spyWithIds("j1/e1/s1/abandoned.pdf", idFailThenSucceed, jobId1, execId1, ArtifactStatus.STAGED);
        Artifact a2 = spyWithIds("j2/e2/s2/promoted.pdf", idConcurrentlyPromoted, jobId2, execId2, ArtifactStatus.STAGED);
        Job job1 = terminalJob(JobStatus.DEAD_LETTER);
        Job job2 = terminalJob(JobStatus.COMPLETED);
        JobExecution exec1 = executionWithStatus(jobId1, ExecutionStatus.FAILED);
        JobExecution exec2 = executionWithStatus(jobId2, ExecutionStatus.SUCCEEDED);

        when(jobRepository.lockByIdForFinalization(jobId1)).thenReturn(Optional.of(job1));
        when(jobRepository.lockByIdForFinalization(jobId2)).thenReturn(Optional.of(job2));
        when(jobExecutionRepository.lockByIdForUpdate(execId1)).thenReturn(Optional.of(exec1));
        when(jobExecutionRepository.lockByIdForUpdate(execId2)).thenReturn(Optional.of(exec2));

        ArtifactService spyService = spy(artifactService);

        when(artifactRepository.findAbandonedStagedArtifacts(any(Instant.class), anyInt()))
                .thenReturn(List.of(a1, a2));
        when(artifactRepository.lockByIdForUpdate(idFailThenSucceed)).thenReturn(Optional.of(a1));
        when(artifactRepository.lockByIdForUpdate(idConcurrentlyPromoted)).thenReturn(Optional.of(a2));
        when(artifactRepository.claimStagedAsDeleting(any(UUID.class), any(Instant.class)))
                .thenAnswer(inv -> idFailThenSucceed.equals(inv.getArgument(0)) ? 1 : 0);
        doThrow(new IOException("Disk permission error")).when(spyService).deleteFileForCleanup(any());

        // First attempt: file1 claimed as DELETING, fails deletion -> DB row retained & claim released for retry
        int firstClean = spyService.cleanupAbandonedStagedArtifacts(Instant.now(), 50);
        assertThat(firstClean).isZero();
        verify(artifactRepository).claimStagedAsDeleting(any(UUID.class), any(Instant.class));
        verify(artifactRepository).releaseDeletingClaim(idFailThenSucceed);
        verify(artifactRepository, never()).deleteDeletingById(any());
        assertThat(Files.exists(file1)).isTrue();
        assertThat(Files.exists(file2)).isTrue();

        // Recovery pass: file1 succeeds -> file1 deleted, then DB row deleted
        doCallRealMethod().when(spyService).deleteFileForCleanup(any());
        Artifact a1Deleting = spyWithIds("j1/e1/s1/abandoned.pdf", idFailThenSucceed, jobId1, execId1, ArtifactStatus.DELETING);
        when(artifactRepository.findRecoverableDeletingArtifacts(any(Instant.class), anyInt()))
                .thenReturn(List.of(a1Deleting));
        when(artifactRepository.lockByIdForUpdate(idFailThenSucceed)).thenReturn(Optional.of(a1Deleting));
        when(artifactRepository.claimDeletingForRecovery(any(UUID.class), any(Instant.class))).thenReturn(1);
        when(artifactRepository.deleteDeletingById(idFailThenSucceed)).thenReturn(1);

        int recovered = spyService.recoverDeletingArtifacts(Instant.now(), 50);
        assertThat(recovered).isEqualTo(1);
        assertThat(Files.exists(file1)).isFalse();
        assertThat(Files.exists(file2)).isTrue();
        verify(artifactRepository).deleteDeletingById(idFailThenSucceed);
        verify(artifactRepository, never()).deleteDeletingById(idConcurrentlyPromoted);
    }

    @Test
    void orphanScanIgnoresSymlinksAndContinuesOnDeletionFailure() throws Exception {
        Path secretFile = outsideDir.resolve("secret.txt");
        Files.writeString(secretFile, "keep-me");
        Files.setLastModifiedTime(secretFile, FileTime.from(Instant.now().minus(48, ChronoUnit.HOURS)));

        Files.createSymbolicLink(tempDir.resolve("dir-link"), outsideDir);
        Path linkDir = tempDir.resolve("j1/e1/s1");
        Files.createDirectories(linkDir);
        Files.createSymbolicLink(linkDir.resolve("file-link.pdf"), secretFile);

        Path failingOrphan = tempDir.resolve("orphan/old-failing.pdf");
        Path deletableOrphan = tempDir.resolve("orphan/old-deletable.pdf");
        Files.createDirectories(failingOrphan.getParent());
        Files.writeString(failingOrphan, "fail");
        Files.writeString(deletableOrphan, "delete");
        FileTime oldTime = FileTime.from(Instant.now().minus(48, ChronoUnit.HOURS));
        Files.setLastModifiedTime(failingOrphan, oldTime);
        Files.setLastModifiedTime(deletableOrphan, oldTime);

        when(artifactRepository.existsByStorageKey(any())).thenReturn(false);

        ArtifactService spyService = spy(artifactService);
        doThrow(new IOException("Busy file")).when(spyService).deleteOrphanFileForCleanup(failingOrphan.toRealPath());

        int deleted = spyService.cleanupOrphanFiles(Instant.now().minus(24, ChronoUnit.HOURS));
        assertThat(deleted).isEqualTo(1);
        assertThat(Files.exists(secretFile)).isTrue();
        assertThat(Files.exists(failingOrphan)).isTrue();
        assertThat(Files.exists(deletableOrphan)).isFalse();
    }

    @Test
    void readyCleanupClaimsDeletingRetainsRowOnIoErrorRecoversAndPrunesEmptyAncestors() throws Exception {
        UUID jobId1 = UUID.randomUUID();
        UUID execId1 = UUID.randomUUID();
        UUID idFailThenSucceed = UUID.randomUUID();
        UUID jobId2 = UUID.randomUUID();
        UUID execId2 = UUID.randomUUID();
        UUID idActiveSkipped = UUID.randomUUID();
        Path file1 = tempDir.resolve("job-1/exec-1/stage-1/report.pdf");
        Path file2 = tempDir.resolve("job-2/exec-2/stage-2/running.pdf");
        Files.createDirectories(file1.getParent());
        Files.createDirectories(file2.getParent());
        Files.writeString(file1, "expired-ready");
        Files.writeString(file2, "running-ready");

        Artifact readyExpired = spyWithIds("job-1/exec-1/stage-1/report.pdf", idFailThenSucceed, jobId1, execId1, ArtifactStatus.READY);
        Artifact readyActive = spyWithIds("job-2/exec-2/stage-2/running.pdf", idActiveSkipped, jobId2, execId2, ArtifactStatus.READY);

        when(jobRepository.lockByIdForFinalization(jobId1)).thenReturn(Optional.of(terminalJob(JobStatus.COMPLETED)));
        when(jobRepository.lockByIdForFinalization(jobId2)).thenReturn(Optional.of(terminalJob(JobStatus.RUNNING)));
        when(jobExecutionRepository.lockByIdForUpdate(execId1)).thenReturn(Optional.of(executionWithStatus(jobId1, ExecutionStatus.SUCCEEDED)));

        ArtifactService spyService = spy(artifactService);
        Instant cutoff = Instant.now().minus(Duration.ofDays(30));

        when(artifactRepository.findExpiredReadyArtifacts(cutoff, 10))
                .thenReturn(List.of(readyExpired, readyActive));
        when(artifactRepository.lockByIdForUpdate(idFailThenSucceed)).thenReturn(Optional.of(readyExpired));
        when(artifactRepository.claimReadyAsDeleting(idFailThenSucceed, cutoff)).thenReturn(1);
        doThrow(new IOException("Transient disk error")).when(spyService).deleteFileForCleanup(any());

        int firstRun = spyService.cleanupExpiredReadyArtifacts(cutoff, 10);
        assertThat(firstRun).isZero();
        verify(artifactRepository).claimReadyAsDeleting(idFailThenSucceed, cutoff);
        verify(artifactRepository).releaseDeletingClaim(idFailThenSucceed);
        verify(artifactRepository, never()).deleteDeletingById(any());
        assertThat(Files.exists(file1)).isTrue();

        doCallRealMethod().when(spyService).deleteFileForCleanup(any());
        Artifact readyDeleting = spyWithIds("job-1/exec-1/stage-1/report.pdf", idFailThenSucceed, jobId1, execId1, ArtifactStatus.DELETING);
        when(artifactRepository.findRecoverableDeletingArtifacts(any(Instant.class), anyInt()))
                .thenReturn(List.of(readyDeleting));
        when(artifactRepository.lockByIdForUpdate(idFailThenSucceed)).thenReturn(Optional.of(readyDeleting));
        when(artifactRepository.claimDeletingForRecovery(any(UUID.class), any(Instant.class))).thenReturn(1);
        when(artifactRepository.deleteDeletingById(idFailThenSucceed)).thenReturn(1);

        int recovered = spyService.recoverDeletingArtifacts(Instant.now(), 10);
        assertThat(recovered).isEqualTo(1);
        assertThat(Files.exists(file1)).isFalse();
        assertThat(Files.exists(tempDir.resolve("job-1/exec-1/stage-1"))).isFalse();
        assertThat(Files.exists(tempDir.resolve("job-1/exec-1"))).isFalse();
        assertThat(Files.exists(tempDir.resolve("job-1"))).isFalse();
        assertThat(Files.exists(file2)).isTrue();
        assertThat(Files.exists(tempDir)).isTrue();
        verify(artifactRepository).deleteDeletingById(idFailThenSucceed);
        verify(artifactRepository, never()).deleteDeletingById(idActiveSkipped);
    }

    @Test
    void orphanCleanupIsBoundedAndPreservesSymlinkParentsWhenPruningEmptyDirs() throws Exception {
        Path externalDir = outsideDir.resolve("linked-target");
        Files.createDirectories(externalDir);
        Path externalFile = externalDir.resolve("keep.txt");
        Files.writeString(externalFile, "preserve");

        Path symlinkedParent = tempDir.resolve("sym-parent");
        Files.createSymbolicLink(symlinkedParent, externalDir);

        FileTime oldTime = FileTime.from(Instant.now().minus(48, ChronoUnit.HOURS));
        Path orphan1 = tempDir.resolve("job-a/exec-a/stage-a/old-1.pdf");
        Path orphan2 = tempDir.resolve("job-b/exec-b/stage-b/old-2.pdf");
        Files.createDirectories(orphan1.getParent());
        Files.createDirectories(orphan2.getParent());
        Files.writeString(orphan1, "o1");
        Files.writeString(orphan2, "o2");
        Files.setLastModifiedTime(orphan1, oldTime);
        Files.setLastModifiedTime(orphan2, oldTime);

        when(artifactRepository.existsByStorageKey(any())).thenReturn(false);

        int firstPass = artifactService.cleanupOrphanFiles(Instant.now().minus(24, ChronoUnit.HOURS), 1);
        assertThat(firstPass).isEqualTo(1);

        int secondPass = artifactService.cleanupOrphanFiles(Instant.now().minus(24, ChronoUnit.HOURS), 1);
        assertThat(secondPass).isEqualTo(1);

        assertThat(Files.exists(orphan1)).isFalse();
        assertThat(Files.exists(orphan2)).isFalse();
        assertThat(Files.exists(tempDir.resolve("job-a"))).isFalse();
        assertThat(Files.exists(tempDir.resolve("job-b"))).isFalse();
        assertThat(Files.isSymbolicLink(symlinkedParent)).isTrue();
        assertThat(Files.exists(externalFile)).isTrue();
    }

    @Test
    void configurationPropertiesRejectNonPositiveRetentionsAndPreserveDefaults() {
        Validator validator = Validation.buildDefaultValidatorFactory().getValidator();

        ArtifactStorageProperties valid = new ArtifactStorageProperties(
                "/var/lib/runweave/artifacts", Duration.ofHours(1), Duration.ofHours(24),
                Duration.ofDays(30), 300_000L, 100);
        assertThat(validator.validate(valid)).isEmpty();
        assertThat(valid.resolvedStorageDir().toString()).isEqualTo("/var/lib/runweave/artifacts");
        assertThat(valid.effectiveReadyRetention()).isEqualTo(Duration.ofDays(30));
        assertThat(valid.effectiveCleanupBatchSize()).isEqualTo(100);
        assertThat(valid.cleanupIntervalMs()).isEqualTo(300_000L);

        ArtifactStorageProperties zeroStaged = new ArtifactStorageProperties(
                "/var/lib/runweave/artifacts", Duration.ZERO, Duration.ofHours(24), 300_000L);
        Set<ConstraintViolation<ArtifactStorageProperties>> zeroStagedViolations = validator.validate(zeroStaged);
        assertThat(zeroStagedViolations).isNotEmpty();
        assertThatThrownBy(zeroStaged::effectiveStagedRetention).isInstanceOf(IllegalStateException.class);

        ArtifactStorageProperties negativeOrphan = new ArtifactStorageProperties(
                "/var/lib/runweave/artifacts", Duration.ofMinutes(10), Duration.ofMinutes(-5), 300_000L);
        assertThat(validator.validate(negativeOrphan)).isNotEmpty();
        assertThatThrownBy(negativeOrphan::effectiveOrphanRetention).isInstanceOf(IllegalStateException.class);

        ArtifactStorageProperties zeroReady = new ArtifactStorageProperties(
                "/var/lib/runweave/artifacts", Duration.ofHours(1), Duration.ofHours(24),
                Duration.ZERO, 300_000L, 100);
        assertThat(validator.validate(zeroReady)).isNotEmpty();
        assertThatThrownBy(zeroReady::effectiveReadyRetention).isInstanceOf(IllegalStateException.class);

        ArtifactStorageProperties zeroDeletingTimeout = new ArtifactStorageProperties(
                "/var/lib/runweave/artifacts", Duration.ofHours(1), Duration.ofHours(24),
                Duration.ofDays(30), Duration.ZERO, 300_000L, 100);
        assertThat(validator.validate(zeroDeletingTimeout)).isNotEmpty();
        assertThatThrownBy(zeroDeletingTimeout::effectiveDeletingRecoveryTimeout)
                .isInstanceOf(IllegalStateException.class);

        ArtifactStorageProperties invalidBatch = new ArtifactStorageProperties(
                "/var/lib/runweave/artifacts", Duration.ofHours(1), Duration.ofHours(24),
                Duration.ofDays(30), 300_000L, 0);
        assertThat(validator.validate(invalidBatch)).isNotEmpty();
        assertThatThrownBy(invalidBatch::effectiveCleanupBatchSize).isInstanceOf(IllegalStateException.class);
    }

    private static Artifact spyWithIds(String storageKey, UUID id, UUID jobId, UUID execId, ArtifactStatus status) {
        Artifact source = new Artifact();
        source.setJobId(jobId);
        source.setExecutionId(execId);
        source.setStorageKey(storageKey);
        source.setStatus(status);
        Artifact spy = spy(source);
        when(spy.getId()).thenReturn(id);
        return spy;
    }

    private static Job terminalJob(JobStatus status) {
        Job job = new Job();
        job.setStatus(status);
        return job;
    }

    private static JobExecution executionWithStatus(UUID jobId, ExecutionStatus status) {
        JobExecution exec = new JobExecution();
        exec.setJobId(jobId);
        exec.setStatus(status);
        return exec;
    }
}
