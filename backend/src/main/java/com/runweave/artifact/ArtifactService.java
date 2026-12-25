package com.runweave.artifact;

import com.runweave.auth.AuthenticatedUser;
import com.runweave.common.config.DemoProperties;
import com.runweave.common.domain.ArtifactStatus;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.exception.ForbiddenException;
import com.runweave.common.exception.ResourceNotFoundException;
import com.runweave.job.Job;
import com.runweave.job.JobExecution;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.PathResource;
import org.springframework.core.io.Resource;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionOperations;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileVisitOption;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.function.ToIntFunction;

@Service
public class ArtifactService {

    private static final Logger log = LoggerFactory.getLogger(ArtifactService.class);
    private static final int MAX_FILENAME_LENGTH = 200;

    private final ConcurrentHashMap<Path, AtomicInteger> activeStagingDirs = new ConcurrentHashMap<>();
    private final ArtifactRepository artifactRepository;
    private final JobRepository jobRepository;
    private final JobExecutionRepository jobExecutionRepository;
    private final ArtifactStorageProperties storageProperties;
    private final TransactionOperations txOperations;
    private final DataSource dataSource;
    @Autowired(required = false)
    private DemoProperties demoProperties;

    @Autowired
    public ArtifactService(ArtifactRepository artifactRepository,
                           JobRepository jobRepository,
                           JobExecutionRepository jobExecutionRepository,
                           ArtifactStorageProperties storageProperties,
                           PlatformTransactionManager transactionManager,
                           @Autowired(required = false) DataSource dataSource) {
        this.artifactRepository = Objects.requireNonNull(artifactRepository, "artifactRepository must not be null");
        this.jobRepository = Objects.requireNonNull(jobRepository, "jobRepository must not be null");
        this.jobExecutionRepository = jobExecutionRepository;
        this.storageProperties = Objects.requireNonNull(storageProperties, "storageProperties must not be null");
        TransactionTemplate template = new TransactionTemplate(
                Objects.requireNonNull(transactionManager, "transactionManager must not be null"));
        template.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.txOperations = template;
        this.dataSource = dataSource;
    }

    public ArtifactService(ArtifactRepository artifactRepository,
                           JobRepository jobRepository,
                           ArtifactStorageProperties storageProperties,
                           PlatformTransactionManager transactionManager,
                           DataSource dataSource) {
        this(artifactRepository, jobRepository, null, storageProperties, transactionManager, dataSource);
    }

    public ArtifactService(ArtifactRepository artifactRepository,
                           JobRepository jobRepository,
                           ArtifactStorageProperties storageProperties,
                           PlatformTransactionManager transactionManager) {
        this(artifactRepository, jobRepository, null, storageProperties, transactionManager, null);
    }

    public ArtifactService(ArtifactRepository artifactRepository,
                           JobRepository jobRepository,
                           ArtifactStorageProperties storageProperties) {
        this(artifactRepository, jobRepository, null, storageProperties);
    }

    public ArtifactService(ArtifactRepository artifactRepository,
                           JobRepository jobRepository,
                           JobExecutionRepository jobExecutionRepository,
                           ArtifactStorageProperties storageProperties) {
        this.artifactRepository = Objects.requireNonNull(artifactRepository, "artifactRepository must not be null");
        this.jobRepository = Objects.requireNonNull(jobRepository, "jobRepository must not be null");
        this.jobExecutionRepository = jobExecutionRepository;
        this.storageProperties = Objects.requireNonNull(storageProperties, "storageProperties must not be null");
        this.txOperations = TransactionOperations.withoutTransaction();
        this.dataSource = null;
    }

    public record ArtifactDownload(Artifact artifact, Resource resource) {}

    public Artifact stageArtifact(UUID jobId,
                                  UUID executionId,
                                  String filename,
                                  String contentType,
                                  String format,
                                  byte[] content) {
        Objects.requireNonNull(jobId, "jobId must not be null");
        Objects.requireNonNull(executionId, "executionId must not be null");
        Objects.requireNonNull(content, "content must not be null");
        if (contentType == null || contentType.isBlank()) {
            throw new IllegalArgumentException("contentType must not be blank");
        }
        if (format == null || format.isBlank()) {
            throw new IllegalArgumentException("format must not be blank");
        }

        String safeFilename = sanitizeFilename(filename);
        UUID stagingId = UUID.randomUUID();
        String storageKey = jobId + "/" + executionId + "/" + stagingId + "/" + safeFilename;
        Path targetPath = resolveStoragePathForWrite(storageKey);
        String checksum = computeSha256Hex(content);
        Path stagingDir = targetPath.getParent();

        boolean activeRegistered = true;
        registerActiveStagingDir(stagingDir);
        try {
            writeFileAtomically(targetPath, content);

            Artifact artifact = new Artifact();
            artifact.setJobId(jobId);
            artifact.setExecutionId(executionId);
            artifact.setFilename(safeFilename);
            artifact.setStorageKey(storageKey);
            artifact.setContentType(contentType.trim());
            artifact.setFormat(format.trim().toUpperCase(Locale.ROOT));
            artifact.setFileSize(content.length);
            artifact.setSha256Checksum(checksum);
            artifact.setStatus(ArtifactStatus.STAGED);

            try {
                return artifactRepository.saveAndFlush(artifact);
            } catch (RuntimeException ex) {
                activeRegistered = false;
                deleteFailedStagingUnitQuietly(targetPath, stagingDir);
                throw ex;
            }
        } finally {
            if (activeRegistered) {
                unregisterActiveStagingDir(stagingDir);
            }
        }
    }

    @Transactional(readOnly = true)
    public ArtifactDownload getDownloadableArtifact(AuthenticatedUser user, UUID artifactId) {
        Objects.requireNonNull(user, "user must not be null");
        Objects.requireNonNull(artifactId, "artifactId must not be null");

        Artifact artifact = artifactRepository.findByIdAndStatus(artifactId, ArtifactStatus.READY)
                .orElseThrow(() -> new ResourceNotFoundException("Artifact not found"));

        Job job = jobRepository.findById(artifact.getJobId())
                .orElseThrow(() -> new ResourceNotFoundException("Artifact not found"));

        if (!user.isAdmin() && !job.getCreatedBy().equals(user.id())) {
            throw new ForbiddenException("You do not have permission to access this artifact");
        }

        Path filePath = resolveStoragePathForExisting(artifact.getStorageKey());
        if (!Files.exists(filePath, LinkOption.NOFOLLOW_LINKS)
                || !Files.isRegularFile(filePath, LinkOption.NOFOLLOW_LINKS)
                || !Files.isReadable(filePath)) {
            throw new ResourceNotFoundException("Artifact file not found");
        }

        return new ArtifactDownload(artifact, new PathResource(filePath));
    }

    @Transactional(readOnly = true)
    public List<ArtifactDtos.ArtifactResponse> listReadyArtifactsForJob(AuthenticatedUser user, UUID jobId) {
        Objects.requireNonNull(user, "user must not be null");
        Objects.requireNonNull(jobId, "jobId must not be null");

        Job job = jobRepository.findById(jobId)
                .orElseThrow(() -> new ResourceNotFoundException("Job not found"));

        if (!user.isAdmin() && !job.getCreatedBy().equals(user.id())) {
            throw new ForbiddenException("You do not have permission to access artifacts for this job");
        }

        return artifactRepository.findByJobIdAndStatusOrderByCreatedAtDesc(jobId, ArtifactStatus.READY)
                .stream()
                .map(ArtifactDtos.ArtifactResponse::from)
                .toList();
    }

    public int cleanupAbandonedStagedArtifacts() {
        Instant cutoff = Instant.now().minus(storageProperties.effectiveStagedRetention());
        return cleanupAbandonedStagedArtifacts(cutoff, storageProperties.effectiveCleanupBatchSize());
    }

    public int cleanupAbandonedStagedArtifacts(Instant cutoff, int batchSize) {
        Objects.requireNonNull(cutoff, "cutoff must not be null");
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be at least 1");
        }

        List<Artifact> candidates = artifactRepository.findAbandonedStagedArtifacts(cutoff, batchSize);
        return executeTwoPhaseCleanup(
                candidates,
                ArtifactStatus.STAGED,
                execution -> execution.getStatus() == ExecutionStatus.FAILED
                        || execution.getStatus() == ExecutionStatus.TIMED_OUT,
                id -> artifactRepository.claimStagedAsDeleting(id, cutoff),
                "abandoned staged");
    }

    public int cleanupExpiredReadyArtifacts() {
        Instant cutoff = Instant.now().minus(storageProperties.effectiveReadyRetention());
        return cleanupExpiredReadyArtifacts(cutoff, storageProperties.effectiveCleanupBatchSize());
    }

    public int cleanupExpiredReadyArtifacts(Instant cutoff, int batchSize) {
        return cleanupReadyArtifactsInternal(cutoff, batchSize, false);
    }

    public int cleanupExpiredDemoReadyArtifacts() {
        DemoProperties effective = demoProperties != null ? demoProperties : DemoProperties.defaults();
        Instant cutoff = Instant.now().minus(effective.effectiveArtifactReadyRetention());
        return cleanupExpiredDemoReadyArtifacts(cutoff, storageProperties.effectiveCleanupBatchSize());
    }

    public int cleanupExpiredDemoReadyArtifacts(Instant cutoff, int batchSize) {
        return cleanupReadyArtifactsInternal(cutoff, batchSize, true);
    }

    private int cleanupReadyArtifactsInternal(Instant cutoff, int batchSize, boolean demoOnly) {
        Objects.requireNonNull(cutoff, "cutoff must not be null");
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be at least 1");
        }

        List<Artifact> candidates = demoOnly
                ? artifactRepository.findExpiredDemoReadyArtifacts(cutoff, batchSize)
                : artifactRepository.findExpiredReadyArtifacts(cutoff, batchSize);
        return executeTwoPhaseCleanup(
                candidates,
                ArtifactStatus.READY,
                execution -> execution.getStatus() != ExecutionStatus.RUNNING,
                id -> artifactRepository.claimReadyAsDeleting(id, cutoff),
                demoOnly ? "expired demo READY" : "expired READY");
    }

    public int recoverDeletingArtifacts() {
        Instant staleCutoff = Instant.now().minus(storageProperties.effectiveDeletingRecoveryTimeout());
        return recoverDeletingArtifacts(staleCutoff, storageProperties.effectiveCleanupBatchSize());
    }

    public int recoverDeletingArtifacts(Instant staleCutoff, int batchSize) {
        Objects.requireNonNull(staleCutoff, "staleCutoff must not be null");
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be at least 1");
        }

        List<Artifact> candidates = artifactRepository.findRecoverableDeletingArtifacts(staleCutoff, batchSize);
        return executeTwoPhaseCleanup(
                candidates,
                ArtifactStatus.DELETING,
                execution -> execution.getStatus() != ExecutionStatus.RUNNING,
                id -> artifactRepository.claimDeletingForRecovery(id, staleCutoff),
                "recoverable DELETING");
    }

    /**
     * Crash-safe two-phase deletion:
     * 1. TX 1 acquires parent locks in global order (jobs -> job_executions -> artifacts)
     *    and transitions the row to DELETING.
     * 2. After TX 1 commits, deletes the file on disk. On IOException, releases the in-progress
     *    lease while keeping status=DELETING for retry.
     * 3. TX 2 deletes the DELETING row only after successful file removal.
     */
    private int executeTwoPhaseCleanup(List<Artifact> candidates,
                                     ArtifactStatus expectedSourceStatus,
                                     Predicate<JobExecution> executionEligible,
                                     ToIntFunction<UUID> claimUpdater,
                                     String artifactKind) {
        int cleaned = 0;
        for (Artifact candidate : candidates) {
            UUID candidateId = candidate.getId();
            Artifact claimed = txOperations.execute(status -> claimArtifactForDeletion(
                    candidate, expectedSourceStatus, executionEligible, claimUpdater));
            if (claimed == null) {
                continue;
            }

            Path targetPath;
            try {
                targetPath = resolveStoragePathForExisting(claimed.getStorageKey());
            } catch (RuntimeException ex) {
                log.warn("Skipping unsafe {} artifact path for id={} key={}: {}",
                        artifactKind, candidateId, claimed.getStorageKey(), ex.getMessage());
                continue;
            }

            try {
                deleteFileForCleanup(targetPath);
            } catch (IOException ex) {
                log.warn("Failed to delete {} artifact file {} (id={}); retaining recoverable DELETING DB record: {}",
                        artifactKind, targetPath, candidateId, ex.getMessage());
                releaseDeletingClaimQuietly(candidateId);
                continue;
            }

            try {
                boolean deleted = Boolean.TRUE.equals(txOperations.execute(
                        status -> artifactRepository.deleteDeletingById(candidateId) == 1));
                if (deleted) {
                    cleaned++;
                    pruneEmptyAncestorsQuietly(targetPath.getParent());
                }
            } catch (RuntimeException ex) {
                log.warn("Failed to delete DELETING DB record for {} artifact id={} after file removal; "
                        + "leaving DELETING row for recovery: {}", artifactKind, candidateId, ex.getMessage());
            }
        }
        return cleaned;
    }

    private Artifact claimArtifactForDeletion(Artifact candidate,
                                              ArtifactStatus expectedSourceStatus,
                                              Predicate<JobExecution> executionEligible,
                                              ToIntFunction<UUID> claimUpdater) {
        UUID candidateId = candidate.getId();
        UUID jobId = candidate.getJobId();
        UUID executionId = candidate.getExecutionId();

        // Global lock order step 1: jobs
        Job job = jobRepository.lockByIdForFinalization(jobId).orElse(null);
        if (job == null
                || job.getStatus() == JobStatus.RUNNING
                || (executionId != null && executionId.equals(job.getActiveExecutionId()))) {
            return null;
        }

        // Global lock order step 2: job_executions
        if (jobExecutionRepository != null) {
            JobExecution execution = jobExecutionRepository.lockByIdForUpdate(executionId).orElse(null);
            if (execution == null
                    || !jobId.equals(execution.getJobId())
                    || !executionEligible.test(execution)) {
                return null;
            }
        }

        // Global lock order step 3: artifacts
        Optional<Artifact> lockedOpt = artifactRepository.lockByIdForUpdate(candidateId);
        if (lockedOpt.isEmpty()) {
            return null;
        }
        Artifact locked = lockedOpt.get();
        if (locked.getStatus() != expectedSourceStatus
                || !jobId.equals(locked.getJobId())
                || !executionId.equals(locked.getExecutionId())) {
            return null;
        }

        if (claimUpdater.applyAsInt(candidateId) != 1) {
            return null;
        }
        return locked;
    }

    private void releaseDeletingClaimQuietly(UUID artifactId) {
        try {
            txOperations.executeWithoutResult(status -> artifactRepository.releaseDeletingClaim(artifactId));
        } catch (RuntimeException ex) {
            log.warn("Failed to release DELETING claim for artifact id={}: {}", artifactId, ex.getMessage());
        }
    }

    public int cleanupOrphanFiles() {
        Instant cutoff = Instant.now().minus(storageProperties.effectiveOrphanRetention());
        return cleanupOrphanFiles(cutoff, storageProperties.effectiveCleanupBatchSize());
    }

    public int cleanupOrphanFiles(Instant cutoff) {
        return cleanupOrphanFiles(cutoff, storageProperties.effectiveCleanupBatchSize());
    }

    public int cleanupOrphanFiles(Instant cutoff, int maxDeletes) {
        Objects.requireNonNull(cutoff, "cutoff must not be null");
        if (maxDeletes < 1) {
            throw new IllegalArgumentException("maxDeletes must be at least 1");
        }
        Path configuredRoot = storageProperties.resolvedStorageDir();
        if (!Files.exists(configuredRoot, LinkOption.NOFOLLOW_LINKS)) {
            return 0;
        }
        if (Files.isSymbolicLink(configuredRoot) || !Files.isDirectory(configuredRoot, LinkOption.NOFOLLOW_LINKS)) {
            log.warn("Skipping orphan artifact scan: storage root {} is a symlink or not a directory", configuredRoot);
            return 0;
        }

        final Path realRoot;
        try {
            validateRootAndAncestorsNoSymlinks(configuredRoot);
            realRoot = configuredRoot.toRealPath();
            if (!realRoot.equals(configuredRoot)
                    || Files.isSymbolicLink(realRoot)
                    || !Files.isDirectory(realRoot, LinkOption.NOFOLLOW_LINKS)) {
                log.warn("Skipping orphan artifact scan: storage root {} is invalid", configuredRoot);
                return 0;
            }
        } catch (IllegalArgumentException | IOException ex) {
            log.warn("Failed to resolve storage root {} during orphan scan: {}", configuredRoot, ex.getMessage());
            return 0;
        }

        if (dataSource == null) {
            return runOrphanScan(realRoot, cutoff, maxDeletes);
        }

        long lockKey = computeOrphanCleanupAdvisoryLockKey(realRoot);
        try (Connection conn = dataSource.getConnection()) {
            if (!tryAcquireAdvisoryLock(conn, lockKey)) {
                log.debug("Skipping orphan artifact scan for {}: another worker holds cleanup lock", realRoot);
                return 0;
            }
            try {
                return runOrphanScan(realRoot, cutoff, maxDeletes);
            } finally {
                releaseAdvisoryLockQuietly(conn, lockKey);
            }
        } catch (SQLException ex) {
            log.warn("Failed to acquire cross-worker orphan cleanup lock for {}: {}", realRoot, ex.getMessage());
            return 0;
        }
    }

    private int runOrphanScan(Path realRoot, Instant cutoff, int maxDeletes) {
        AtomicInteger deletedCount = new AtomicInteger(0);
        Map<Path, Instant> preVisitMtimes = new HashMap<>();
        Set<Path> dirsWithDeletedOrphans = new HashSet<>();
        Set<Path> deletedFileParents = new HashSet<>();

        try {
            Files.walkFileTree(realRoot, EnumSet.noneOf(FileVisitOption.class), Integer.MAX_VALUE, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
                    if (deletedCount.get() >= maxDeletes) {
                        return FileVisitResult.TERMINATE;
                    }
                    if (attrs.isSymbolicLink()) {
                        log.warn("Skipping symlink directory during orphan scan: {}", dir);
                        return FileVisitResult.SKIP_SUBTREE;
                    }
                    try {
                        Path realDir = dir.toRealPath();
                        if (!realDir.startsWith(realRoot)) {
                            log.warn("Skipping directory outside storage root during orphan scan: {}", dir);
                            return FileVisitResult.SKIP_SUBTREE;
                        }
                        if (isUnderActiveStagingDir(realDir, realRoot)
                                || isPathProtectedByActiveExecution(realDir, realRoot)) {
                            return FileVisitResult.SKIP_SUBTREE;
                        }
                        preVisitMtimes.put(dir, attrs.lastModifiedTime().toInstant());
                    } catch (IOException ex) {
                        log.warn("Failed to inspect directory {} during orphan scan: {}", dir, ex.getMessage());
                        return FileVisitResult.SKIP_SUBTREE;
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
                    if (deletedCount.get() >= maxDeletes) {
                        return FileVisitResult.TERMINATE;
                    }
                    if (attrs.isSymbolicLink()) {
                        log.warn("Skipping symlink file during orphan scan: {}", file);
                        return FileVisitResult.CONTINUE;
                    }
                    if (!attrs.isRegularFile()) {
                        return FileVisitResult.CONTINUE;
                    }
                    try {
                        Path realFile = file.toRealPath();
                        if (!realFile.startsWith(realRoot)) {
                            log.warn("Skipping file outside storage root during orphan scan: {}", file);
                            return FileVisitResult.CONTINUE;
                        }
                        if (isUnderActiveStagingDir(realFile, realRoot)
                                || isPathProtectedByActiveExecution(realFile.getParent(), realRoot)) {
                            return FileVisitResult.CONTINUE;
                        }
                        if (!attrs.lastModifiedTime().toInstant().isBefore(cutoff)) {
                            return FileVisitResult.CONTINUE;
                        }
                        String relativeKey = realRoot.relativize(file).toString().replace(File.separatorChar, '/');
                        if (artifactRepository.existsByStorageKey(relativeKey)) {
                            return FileVisitResult.CONTINUE;
                        }
                        if (isUnderActiveStagingDir(realFile, realRoot)
                                || isPathProtectedByActiveExecution(realFile.getParent(), realRoot)) {
                            return FileVisitResult.CONTINUE;
                        }
                        if (deleteOrphanFileForCleanup(file)) {
                            deletedFileParents.add(file.getParent());
                            recordDeletedOrphanAncestors(file.getParent(), realRoot, dirsWithDeletedOrphans);
                            if (deletedCount.incrementAndGet() >= maxDeletes) {
                                return FileVisitResult.TERMINATE;
                            }
                        }
                    } catch (Exception ex) {
                        log.warn("Failed to process potential orphan artifact file {}: {}", file, ex.getMessage());
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path file, IOException exc) {
                    log.warn("Failed to access path {} during orphan scan: {}", file, exc.getMessage());
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path dir, IOException exc) {
                    if (exc != null) {
                        log.warn("Error finishing directory scan for {}: {}", dir, exc.getMessage());
                        return FileVisitResult.CONTINUE;
                    }
                    if (!dir.equals(realRoot)
                            && dir.startsWith(realRoot)
                            && !Files.isSymbolicLink(dir)
                            && Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)
                            && !isUnderOrAncestorOfActiveStagingDir(dir, realRoot)
                            && !isPathProtectedByActiveExecution(dir, realRoot)) {
                        try {
                            Path realDir = dir.toRealPath();
                            if (!realDir.startsWith(realRoot) || realDir.equals(realRoot)) {
                                return FileVisitResult.CONTINUE;
                            }
                            Instant preVisitMtime = preVisitMtimes.get(dir);
                            boolean eligible = dirsWithDeletedOrphans.contains(dir)
                                    || (preVisitMtime != null && preVisitMtime.isBefore(cutoff));
                            if (eligible) {
                                Files.deleteIfExists(dir);
                            }
                        } catch (DirectoryNotEmptyException ignored) {
                            // Directory still contains active, recent, or referenced files
                        } catch (IOException ex) {
                            log.warn("Failed to prune empty orphan directory {}: {}", dir, ex.getMessage());
                        }
                    }
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (Exception ex) {
            log.warn("Orphan artifact scan aborted with error: {}", ex.getMessage());
        } finally {
            for (Path deletedParent : deletedFileParents) {
                pruneEmptyAncestorsQuietly(deletedParent);
            }
        }
        return deletedCount.get();
    }

    protected void deleteFileForCleanup(Path targetPath) throws IOException {
        Files.deleteIfExists(targetPath);
    }

    protected boolean deleteOrphanFileForCleanup(Path targetPath) throws IOException {
        return Files.deleteIfExists(targetPath);
    }

    Path resolveStoragePath(String storageKey) {
        return resolveStoragePathForExisting(storageKey);
    }

    Path resolveStoragePathForWrite(String storageKey) {
        Path configuredRoot = validateRelativeStorageKey(storageKey);
        try {
            Path realRoot = validateAndPrepareRoot(configuredRoot);
            Path relative = Path.of(storageKey);
            Path resolved = realRoot.resolve(relative).normalize();
            assertInsideRootAndNoSymlinks(realRoot, resolved, relative);
            Path parent = resolved.getParent();
            if (parent != null && !parent.equals(realRoot)) {
                createDirectoriesInsideRoot(realRoot, parent);
            }
            assertInsideRootAndNoSymlinks(realRoot, resolved, relative);
            return resolved;
        } catch (IOException ex) {
            throw new UncheckedIOException("Failed to prepare artifact storage path", ex);
        }
    }

    private Path resolveStoragePathForExisting(String storageKey) {
        Path configuredRoot = validateRelativeStorageKey(storageKey);
        try {
            validateRootAndAncestorsNoSymlinks(configuredRoot);
            if (!Files.exists(configuredRoot, LinkOption.NOFOLLOW_LINKS)) {
                Path normalized = configuredRoot.resolve(storageKey).normalize();
                if (!normalized.startsWith(configuredRoot) || normalized.equals(configuredRoot)) {
                    throw new IllegalArgumentException("Invalid artifact storage path");
                }
                return normalized;
            }
            Path realRoot = validateExistingRealRoot(configuredRoot);
            Path relative = Path.of(storageKey);
            Path resolved = realRoot.resolve(relative).normalize();
            assertInsideRootAndNoSymlinks(realRoot, resolved, relative);
            return resolved;
        } catch (IOException ex) {
            throw new UncheckedIOException("Failed to resolve artifact storage path", ex);
        }
    }

    private Path validateAndPrepareRoot(Path configuredRoot) throws IOException {
        validateRootAndAncestorsNoSymlinks(configuredRoot);
        if (!Files.exists(configuredRoot, LinkOption.NOFOLLOW_LINKS)) {
            Files.createDirectories(configuredRoot);
        }
        validateRootAndAncestorsNoSymlinks(configuredRoot);
        return validateExistingRealRoot(configuredRoot);
    }

    private Path validateExistingRealRoot(Path configuredRoot) throws IOException {
        if (Files.isSymbolicLink(configuredRoot) || !Files.isDirectory(configuredRoot, LinkOption.NOFOLLOW_LINKS)) {
            throw new IllegalArgumentException("Artifact storage root must be a real directory");
        }
        Path realRoot = configuredRoot.toRealPath();
        if (!realRoot.equals(configuredRoot)
                || Files.isSymbolicLink(realRoot)
                || !Files.isDirectory(realRoot, LinkOption.NOFOLLOW_LINKS)) {
            throw new IllegalArgumentException("Artifact storage root must resolve to a real non-symlink directory");
        }
        return realRoot;
    }

    private static void validateRootAndAncestorsNoSymlinks(Path configuredRoot) throws IOException {
        Path normalizedRoot = configuredRoot.toAbsolutePath().normalize();
        Path cursor = normalizedRoot.getRoot();
        if (cursor == null) {
            throw new IllegalArgumentException("Artifact storage root must have a filesystem root");
        }
        for (Path segment : normalizedRoot) {
            cursor = cursor.resolve(segment);
            if (Files.exists(cursor, LinkOption.NOFOLLOW_LINKS)) {
                if (Files.isSymbolicLink(cursor)) {
                    throw new IllegalArgumentException(
                            "Symbolic links are not permitted in artifact storage root or its ancestors: " + cursor);
                }
                if (!Files.isDirectory(cursor, LinkOption.NOFOLLOW_LINKS)) {
                    throw new IllegalArgumentException(
                            "Artifact storage root and existing ancestors must be real directories: " + cursor);
                }
            }
        }
    }

    private static void createDirectoriesInsideRoot(Path realRoot, Path targetParent) throws IOException {
        Path normalizedParent = targetParent.toAbsolutePath().normalize();
        if (!normalizedParent.startsWith(realRoot) || normalizedParent.equals(realRoot)) {
            throw new IllegalArgumentException("Invalid artifact parent directory");
        }
        final int maxAttempts = 3;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                createDirectoryChainInsideRoot(realRoot, normalizedParent);
                return;
            } catch (NoSuchFileException ex) {
                if (attempt == maxAttempts) {
                    throw ex;
                }
            }
        }
    }

    private static void createDirectoryChainInsideRoot(Path realRoot, Path normalizedParent) throws IOException {
        Path cursor = realRoot;
        for (Path segment : realRoot.relativize(normalizedParent)) {
            cursor = cursor.resolve(segment).normalize();
            if (!cursor.startsWith(realRoot) || cursor.equals(realRoot)) {
                throw new IllegalArgumentException("Artifact parent directory escapes storage root");
            }
            if (!Files.exists(cursor, LinkOption.NOFOLLOW_LINKS)) {
                try {
                    Files.createDirectory(cursor);
                } catch (FileAlreadyExistsException ignored) {
                    // Concurrently created by another worker; validated immediately below
                }
            }
            if (Files.isSymbolicLink(cursor) || !Files.isDirectory(cursor, LinkOption.NOFOLLOW_LINKS)) {
                throw new IllegalArgumentException("Artifact parent directory must not traverse symlinks");
            }
            Path realCursor = cursor.toRealPath();
            if (!realCursor.startsWith(realRoot) || realCursor.equals(realRoot)) {
                throw new IllegalArgumentException("Artifact parent directory escapes storage root");
            }
        }
    }

    private Path validateRelativeStorageKey(String storageKey) {
        if (storageKey == null || storageKey.isBlank()) {
            throw new IllegalArgumentException("storageKey must not be blank");
        }
        Path root = storageProperties.resolvedStorageDir();
        Path candidate = Path.of(storageKey);
        if (candidate.isAbsolute()) {
            throw new IllegalArgumentException("storageKey must be relative");
        }
        Path normalized = root.resolve(candidate).normalize();
        if (!normalized.startsWith(root) || normalized.equals(root)) {
            throw new IllegalArgumentException("Invalid artifact storage path");
        }
        return root;
    }

    private static void assertInsideRootAndNoSymlinks(Path realRoot, Path resolved, Path relative) throws IOException {
        if (!resolved.startsWith(realRoot) || resolved.equals(realRoot)) {
            throw new IllegalArgumentException("Invalid artifact storage path");
        }
        Path cursor = realRoot;
        for (Path segment : relative) {
            cursor = cursor.resolve(segment).normalize();
            if (!cursor.startsWith(realRoot)) {
                throw new IllegalArgumentException("Invalid artifact storage path");
            }
            if (Files.exists(cursor, LinkOption.NOFOLLOW_LINKS)) {
                if (Files.isSymbolicLink(cursor)) {
                    throw new IllegalArgumentException("Symbolic links are not permitted in artifact storage path");
                }
                if (!cursor.toRealPath().startsWith(realRoot)) {
                    throw new IllegalArgumentException("Artifact storage path escapes storage root");
                }
            }
        }
    }

    static String sanitizeFilename(String rawFilename) {
        if (rawFilename == null || rawFilename.isBlank()) {
            throw new IllegalArgumentException("filename must not be blank");
        }
        if (rawFilename.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("filename must not contain null bytes");
        }
        String trimmed = rawFilename.trim();
        if (trimmed.contains("/") || trimmed.contains("\\") || trimmed.contains("..")) {
            throw new IllegalArgumentException("filename must not contain path separators or traversal sequences");
        }
        String sanitized = trimmed.replaceAll("[^A-Za-z0-9._-]", "-");
        if (sanitized.isBlank() || ".".equals(sanitized) || "..".equals(sanitized)) {
            throw new IllegalArgumentException("filename is invalid after sanitization");
        }
        return sanitized.length() > MAX_FILENAME_LENGTH
                ? sanitized.substring(0, MAX_FILENAME_LENGTH)
                : sanitized;
    }

    private static String computeSha256Hex(byte[] content) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(content));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", e);
        }
    }

    void writeFileAtomically(Path targetPath, byte[] content) {
        try {
            Path configuredRoot = storageProperties.resolvedStorageDir();
            Path realRoot = validateAndPrepareRoot(configuredRoot);
            Path normalizedTarget = targetPath.toAbsolutePath().normalize();
            if (!normalizedTarget.startsWith(realRoot) || normalizedTarget.equals(realRoot)) {
                throw new IllegalArgumentException("Artifact target path must remain inside storage root");
            }
            Path relativeTarget = realRoot.relativize(normalizedTarget);
            assertInsideRootAndNoSymlinks(realRoot, normalizedTarget, relativeTarget);

            Path parent = normalizedTarget.getParent();
            if (parent != null && !parent.equals(realRoot)) {
                createDirectoriesInsideRoot(realRoot, parent);
            }
            assertInsideRootAndNoSymlinks(realRoot, normalizedTarget, relativeTarget);

            Path tempFile = Files.createTempFile(parent, ".staging-", ".tmp");
            try {
                Files.write(tempFile, content);
                if (Files.exists(normalizedTarget, LinkOption.NOFOLLOW_LINKS)) {
                    throw new FileAlreadyExistsException(normalizedTarget.toString());
                }
                try {
                    Files.move(tempFile, normalizedTarget, StandardCopyOption.ATOMIC_MOVE);
                } catch (AtomicMoveNotSupportedException ignored) {
                    if (Files.exists(normalizedTarget, LinkOption.NOFOLLOW_LINKS)) {
                        throw new FileAlreadyExistsException(normalizedTarget.toString());
                    }
                    Files.move(tempFile, normalizedTarget);
                }
            } catch (IOException | RuntimeException ex) {
                try {
                    Files.deleteIfExists(tempFile);
                } catch (IOException cleanupEx) {
                    ex.addSuppressed(cleanupEx);
                }
                throw ex;
            }
        } catch (IOException ex) {
            throw new UncheckedIOException("Failed to write staged artifact to " + targetPath, ex);
        }
    }

    private void registerActiveStagingDir(Path stagingDir) {
        if (stagingDir == null) {
            return;
        }
        Path normalized = stagingDir.toAbsolutePath().normalize();
        activeStagingDirs.computeIfAbsent(normalized, ignored -> new AtomicInteger(0)).incrementAndGet();
    }

    private void unregisterActiveStagingDir(Path stagingDir) {
        if (stagingDir == null) {
            return;
        }
        Path normalized = stagingDir.toAbsolutePath().normalize();
        activeStagingDirs.computeIfPresent(normalized, (key, count) ->
                count.decrementAndGet() <= 0 ? null : count);
    }

    private boolean isUnderActiveStagingDir(Path path, Path realRoot) {
        if (activeStagingDirs.isEmpty() || path == null) {
            return false;
        }
        Path cursor = path.toAbsolutePath().normalize();
        while (cursor != null && cursor.startsWith(realRoot) && !cursor.equals(realRoot)) {
            if (activeStagingDirs.containsKey(cursor)) {
                return true;
            }
            cursor = cursor.getParent();
        }
        return false;
    }

    private boolean isUnderOrAncestorOfActiveStagingDir(Path dir, Path realRoot) {
        if (activeStagingDirs.isEmpty() || dir == null) {
            return false;
        }
        Path normalized = dir.toAbsolutePath().normalize();
        if (isUnderActiveStagingDir(normalized, realRoot)) {
            return true;
        }
        for (Path active : activeStagingDirs.keySet()) {
            if (active.startsWith(normalized)) {
                return true;
            }
        }
        return false;
    }

    private boolean isPathProtectedByActiveExecution(Path path, Path realRoot) {
        if (path == null) {
            return false;
        }
        Path normalized = path.toAbsolutePath().normalize();
        if (!normalized.startsWith(realRoot) || normalized.equals(realRoot)) {
            return false;
        }
        Path relative = realRoot.relativize(normalized);
        int depth = relative.getNameCount();
        if (depth < 1) {
            return false;
        }
        UUID jobId = parseUuidOrNull(relative.getName(0).toString());
        if (jobId == null) {
            return false;
        }
        if (depth == 1) {
            return artifactRepository.isJobActiveForArtifactStorage(jobId);
        }
        UUID executionId = parseUuidOrNull(relative.getName(1).toString());
        if (executionId == null) {
            return artifactRepository.isJobActiveForArtifactStorage(jobId);
        }
        return artifactRepository.isExecutionActiveForArtifactStorage(jobId, executionId);
    }

    private static UUID parseUuidOrNull(String segment) {
        if (segment == null || segment.length() != 36) {
            return null;
        }
        try {
            return UUID.fromString(segment);
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }

    private static void recordDeletedOrphanAncestors(Path startDir, Path realRoot, Set<Path> dirsWithDeletedOrphans) {
        Path cursor = startDir;
        while (cursor != null && !cursor.equals(realRoot) && cursor.startsWith(realRoot)) {
            dirsWithDeletedOrphans.add(cursor);
            cursor = cursor.getParent();
        }
    }

    private static long computeOrphanCleanupAdvisoryLockKey(Path realRoot) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(("runweave-orphan-cleanup:" + realRoot).getBytes(StandardCharsets.UTF_8));
            return ByteBuffer.wrap(hash, 0, Long.BYTES).getLong();
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", ex);
        }
    }

    private static boolean tryAcquireAdvisoryLock(Connection conn, long lockKey) throws SQLException {
        try (PreparedStatement stmt = conn.prepareStatement("SELECT pg_try_advisory_lock(?)")) {
            stmt.setLong(1, lockKey);
            try (ResultSet rs = stmt.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    private static void releaseAdvisoryLockQuietly(Connection conn, long lockKey) {
        try (PreparedStatement stmt = conn.prepareStatement("SELECT pg_advisory_unlock(?)")) {
            stmt.setLong(1, lockKey);
            stmt.executeQuery();
        } catch (SQLException ex) {
            log.warn("Failed to release orphan cleanup advisory lock {}: {}", lockKey, ex.getMessage());
        }
    }

    private void deleteFailedStagingUnitQuietly(Path targetPath, Path stagingDir) {
        try {
            Files.deleteIfExists(targetPath);
        } catch (IOException ex) {
            log.warn("Failed to delete staged artifact file {}: {}", targetPath, ex.getMessage());
        } finally {
            unregisterActiveStagingDir(stagingDir);
        }
        pruneEmptyAncestorsQuietly(targetPath.getParent());
    }

    private void pruneEmptyAncestorsQuietly(Path startDir) {
        if (startDir == null) {
            return;
        }
        try {
            Path configuredRoot = storageProperties.resolvedStorageDir();
            if (!Files.exists(configuredRoot, LinkOption.NOFOLLOW_LINKS)) {
                return;
            }
            validateRootAndAncestorsNoSymlinks(configuredRoot);
            Path realRoot = validateExistingRealRoot(configuredRoot);
            Path cursor = startDir.toAbsolutePath().normalize();
            while (cursor != null && !cursor.equals(realRoot) && cursor.startsWith(realRoot)) {
                if (Files.exists(cursor, LinkOption.NOFOLLOW_LINKS)) {
                    if (Files.isSymbolicLink(cursor) || !Files.isDirectory(cursor, LinkOption.NOFOLLOW_LINKS)) {
                        break;
                    }
                    Path realCursor = cursor.toRealPath();
                    if (!realCursor.startsWith(realRoot) || realCursor.equals(realRoot)) {
                        break;
                    }
                    if (isUnderOrAncestorOfActiveStagingDir(cursor, realRoot)
                            || isPathProtectedByActiveExecution(cursor, realRoot)) {
                        break;
                    }
                    try {
                        Files.deleteIfExists(cursor);
                    } catch (DirectoryNotEmptyException ignored) {
                        break;
                    }
                }
                cursor = cursor.getParent();
            }
        } catch (Exception ex) {
            log.warn("Failed to prune empty staging directory {}: {}", startDir, ex.getMessage());
        }
    }
}
