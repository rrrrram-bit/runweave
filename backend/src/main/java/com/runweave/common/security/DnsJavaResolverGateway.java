package com.runweave.common.security;

import com.runweave.common.security.DnsResolutionException.FailureReason;
import com.runweave.worker.handler.ExecutionControl;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.xbill.DNS.AAAARecord;
import org.xbill.DNS.ARecord;
import org.xbill.DNS.CNAMERecord;
import org.xbill.DNS.DClass;
import org.xbill.DNS.Message;
import org.xbill.DNS.Name;
import org.xbill.DNS.Rcode;
import org.xbill.DNS.Record;
import org.xbill.DNS.Section;
import org.xbill.DNS.SimpleResolver;
import org.xbill.DNS.TextParseException;
import org.xbill.DNS.Type;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Bounded, root-anchored {@code dnsjava} resolver gateway.
 *
 * <p>Uses {@link SimpleResolver#sendAsync(Message, Executor)} with a bounded executor owned by this
 * bean, explicit per-query timeouts, question verification, answer owner-name validation,
 * explicit CNAME loop detection, CNAME depth limits, and combined answer limits.
 *
 * <p><strong>NIO selector ownership:</strong> {@code dnsjava}'s {@code NioClient} maintains a
 * process-wide static {@code Selector} thread and JVM shutdown hook shared across all resolver
 * instances. Accordingly, {@link #close()} only shuts down the {@link ExecutorService} owned by
 * this gateway and never calls {@code NioClient.close()}.
 */
@Component
public class DnsJavaResolverGateway implements DnsResolverGateway, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(DnsJavaResolverGateway.class);

    static final Duration DEFAULT_QUERY_TIMEOUT = Duration.ofSeconds(3);
    static final long SHUTDOWN_AWAIT_SECONDS = 2L;
    static final int MAX_CNAME_HOPS = 5;
    static final int MAX_COMBINED_ADDRESSES = 16;

    @FunctionalInterface
    interface AsyncDnsExchange {
        CompletionStage<Message> sendAsync(Message query, Duration queryTimeout, Executor executor)
                throws UnknownHostException;
    }

    interface LifecycleProbe {
        LifecycleProbe NOOP = new LifecycleProbe() {};

        default void beforeTaskSubmit(boolean isA) {}

        default void afterTaskPublishBeforeExecute(boolean isA) {}

        default void beforeTaskStartGate(boolean isA) {}

        default void beforeHandlePublish(boolean isA) {}
    }

    private final ExecutorService executor;
    private final AsyncDnsExchange exchange;
    private final boolean ownsExecutor;
    private final LifecycleProbe lifecycleProbe;

    public DnsJavaResolverGateway() {
        this(createBoundedExecutor(), DnsJavaResolverGateway::defaultSendAsync, true, LifecycleProbe.NOOP);
    }

    DnsJavaResolverGateway(ExecutorService executor, AsyncDnsExchange exchange, boolean ownsExecutor) {
        this(executor, exchange, ownsExecutor, LifecycleProbe.NOOP);
    }

    DnsJavaResolverGateway(
            ExecutorService executor,
            AsyncDnsExchange exchange,
            boolean ownsExecutor,
            LifecycleProbe lifecycleProbe) {
        this.executor = Objects.requireNonNull(executor, "executor must not be null");
        this.exchange = Objects.requireNonNull(exchange, "exchange must not be null");
        this.ownsExecutor = ownsExecutor;
        this.lifecycleProbe = Objects.requireNonNull(lifecycleProbe, "lifecycleProbe must not be null");
    }

    private static ExecutorService createBoundedExecutor() {
        AtomicInteger counter = new AtomicInteger(1);
        ThreadFactory factory = runnable -> {
            Thread t = new Thread(runnable, "dnsjava-resolver-" + counter.getAndIncrement());
            t.setDaemon(true);
            return t;
        };
        return new ThreadPoolExecutor(
                2,
                16,
                30L,
                TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(64),
                factory,
                new ThreadPoolExecutor.AbortPolicy()
        );
    }

    private static CompletionStage<Message> defaultSendAsync(
            Message query,
            Duration queryTimeout,
            Executor executor
    ) throws UnknownHostException {
        SimpleResolver resolver = new SimpleResolver();
        resolver.setTimeout(queryTimeout);
        return resolver.sendAsync(query, executor);
    }

    @Override
    public List<InetAddress> resolveAll(String asciiHost, Duration timeout) throws UnknownHostException {
        try {
            return resolveAll(asciiHost, timeout, ExecutionControl.unbounded());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DnsResolutionException(
                    FailureReason.TEMPORARY_FAILURE,
                    "DNS resolution interrupted for host: " + asciiHost,
                    e);
        }
    }

    @Override
    public List<InetAddress> resolveAll(
            String asciiHost,
            Duration timeout,
            ExecutionControl executionControl
    ) throws UnknownHostException, InterruptedException {
        Objects.requireNonNull(executionControl, "executionControl must not be null");
        if (asciiHost == null || asciiHost.isBlank()) {
            throw new DnsResolutionException(FailureReason.INVALID_RESPONSE, "Hostname must not be blank");
        }
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("DNS resolution interrupted for host: " + asciiHost);
        }
        executionControl.isExpired();
        if (executionControl.isCancelled()) {
            throw DnsResolutionException.cancelled(asciiHost, executionControl.cancellationReason().orElse(null));
        }

        Duration effectiveBudget = (timeout == null || timeout.isZero() || timeout.isNegative())
                ? DEFAULT_QUERY_TIMEOUT
                : (timeout.compareTo(DEFAULT_QUERY_TIMEOUT) > 0 ? DEFAULT_QUERY_TIMEOUT : timeout);

        long configuredDeadline = System.nanoTime() + effectiveBudget.toNanos();
        OptionalLong execDeadlineOpt = executionControl.deadlineNanos();
        long overallDeadlineNanos = (execDeadlineOpt.isPresent()
                && (execDeadlineOpt.getAsLong() - configuredDeadline) <= 0L)
                ? execDeadlineOpt.getAsLong()
                : configuredDeadline;

        Name currentName = toRootAnchoredName(asciiHost);
        Set<Name> visitedNames = new HashSet<>();
        visitedNames.add(currentName);

        Set<InetAddress> collected = new LinkedHashSet<>();
        for (int hop = 0; hop <= MAX_CNAME_HOPS; hop++) {
            executionControl.isExpired();
            if (executionControl.isCancelled()) {
                throw DnsResolutionException.cancelled(asciiHost, executionControl.cancellationReason().orElse(null));
            }
            long remainingNanos = overallDeadlineNanos - System.nanoTime();
            if (remainingNanos <= 0L) {
                executionControl.isExpired();
                if (executionControl.isCancelled()) {
                    throw DnsResolutionException.cancelled(
                            asciiHost, executionControl.cancellationReason().orElse(null));
                }
                throw new DnsResolutionException(
                        FailureReason.TIMEOUT, "DNS resolution timed out for host: " + asciiHost);
            }
            Duration hopTimeout = Duration.ofNanos(Math.min(remainingNanos, effectiveBudget.toNanos()));

            Message queryA = Message.newQuery(Record.newRecord(currentName, Type.A, DClass.IN));
            Message queryAAAA = Message.newQuery(Record.newRecord(currentName, Type.AAAA, DClass.IN));

            HopMessages hopMessages = resolveSingleHop(
                    asciiHost, queryA, queryAAAA, hopTimeout, overallDeadlineNanos, executionControl);

            FamilyOutcome outcomeA = extractFamily(
                    hopMessages.respA(), currentName, Type.A, asciiHost, visitedNames);
            FamilyOutcome outcomeAAAA = extractFamily(
                    hopMessages.respAAAA(), currentName, Type.AAAA, asciiHost, visitedNames);

            collected.addAll(outcomeA.addresses());
            collected.addAll(outcomeAAAA.addresses());

            if (collected.size() > MAX_COMBINED_ADDRESSES) {
                throw new DnsResolutionException(
                        FailureReason.ADDRESS_LIMIT_EXCEEDED,
                        "DNS response exceeded maximum combined address count ("
                                + MAX_COMBINED_ADDRESSES + ") for: " + asciiHost);
            }

            if (!collected.isEmpty()) {
                executionControl.isExpired();
                if (executionControl.isCancelled()) {
                    throw DnsResolutionException.cancelled(
                            asciiHost, executionControl.cancellationReason().orElse(null));
                }
                return List.copyOf(collected);
            }

            Name cnameFromA = outcomeA.cnameTarget();
            Name cnameFromAAAA = outcomeAAAA.cnameTarget();
            if (cnameFromA != null && cnameFromAAAA != null && !cnameFromA.equals(cnameFromAAAA)) {
                throw new DnsResolutionException(
                        FailureReason.INVALID_RESPONSE,
                        "Conflicting CNAME targets across A and AAAA responses for: " + asciiHost);
            }
            Name nextCname = cnameFromA != null ? cnameFromA : cnameFromAAAA;
            if (nextCname == null) {
                throw new DnsResolutionException(
                        FailureReason.NODATA, "No usable A or AAAA records found for host: " + asciiHost);
            }
            if (!visitedNames.add(nextCname)) {
                throw new DnsResolutionException(
                        FailureReason.CNAME_LOOP, "DNS CNAME loop detected for host: " + asciiHost);
            }
            if (hop == MAX_CNAME_HOPS) {
                throw new DnsResolutionException(
                        FailureReason.CNAME_LOOP,
                        "DNS CNAME chain exceeded maximum depth (" + MAX_CNAME_HOPS + ") for host: " + asciiHost);
            }
            currentName = nextCname;
        }

        throw new DnsResolutionException(FailureReason.TEMPORARY_FAILURE, "DNS resolution failed for host: " + asciiHost);
    }

    private HopMessages resolveSingleHop(
            String asciiHost,
            Message queryA,
            Message queryAAAA,
            Duration hopTimeout,
            long overallDeadlineNanos,
            ExecutionControl executionControl
    ) throws UnknownHostException, InterruptedException {
        DnsHopLifecycle lifecycle = new DnsHopLifecycle(asciiHost, executionControl, lifecycleProbe);
        AutoCloseable cancelReg = executionControl.onCancel(lifecycle::abortForExecutionCancellation);
        try {
            FutureTask<CompletableFuture<Message>> taskA =
                    lifecycle.submitQuery(true, queryA, hopTimeout, executor, exchange);
            FutureTask<CompletableFuture<Message>> taskAAAA =
                    lifecycle.submitQuery(false, queryAAAA, hopTimeout, executor, exchange);

            CompletableFuture<Message> handleA = lifecycle.awaitTaskHandle(taskA, overallDeadlineNanos);
            CompletableFuture<Message> handleAAAA = lifecycle.awaitTaskHandle(taskAAAA, overallDeadlineNanos);

            lifecycle.awaitCombined(handleA, handleAAAA, overallDeadlineNanos);
            return new HopMessages(handleA.join(), handleAAAA.join());
        } finally {
            try {
                cancelReg.close();
            } catch (Exception ignored) {
                // Best-effort listener cleanup
            }
            lifecycle.cleanup();
        }
    }

    private static Name toRootAnchoredName(String asciiHost) throws UnknownHostException {
        try {
            String normalized = asciiHost.endsWith(".") ? asciiHost : asciiHost + ".";
            return Name.fromString(normalized, Name.root);
        } catch (TextParseException e) {
            throw new DnsResolutionException(
                    FailureReason.INVALID_RESPONSE, "Invalid DNS hostname: " + asciiHost, e);
        }
    }

    private static Name anchorTarget(Name target, String originalHost) throws UnknownHostException {
        if (target == null) {
            throw new UnknownHostException("Malformed null CNAME target for host: " + originalHost);
        }
        return target.isAbsolute() ? target : toRootAnchoredName(target.toString());
    }

    private static FamilyOutcome extractFamily(
            Message response,
            Name expectedOwner,
            int expectedType,
            String originalHost,
            Set<Name> priorVisited
    ) throws UnknownHostException {
        if (response == null) {
            throw new UnknownHostException("Empty DNS response for host: " + originalHost);
        }
        Record question = response.getQuestion();
        if (question == null
                || !expectedOwner.equals(question.getName())
                || question.getType() != expectedType
                || question.getDClass() != DClass.IN) {
            throw new UnknownHostException("DNS response question mismatch for host: " + originalHost);
        }

        int rcode = response.getRcode();
        if (rcode == Rcode.NXDOMAIN) {
            throw new DnsResolutionException(FailureReason.NXDOMAIN, "DNS NXDOMAIN for host: " + originalHost);
        }
        if (rcode == Rcode.SERVFAIL || rcode == Rcode.REFUSED || rcode == Rcode.NOTIMP) {
            throw new DnsResolutionException(
                    FailureReason.SERVFAIL,
                    "DNS query failed with rcode " + Rcode.string(rcode) + " for host: " + originalHost);
        }
        if (rcode != Rcode.NOERROR) {
            throw new DnsResolutionException(
                    FailureReason.INVALID_RESPONSE,
                    "DNS query failed with rcode " + Rcode.string(rcode) + " for host: " + originalHost);
        }

        List<Record> answerRecords = response.getSection(Section.ANSWER);
        Name activeOwner = expectedOwner;
        Set<Name> inPacketVisited = new HashSet<>(priorVisited);

        for (int step = 0; step <= MAX_CNAME_HOPS; step++) {
            List<InetAddress> matchingAddresses = new ArrayList<>();
            Set<Name> matchingCnames = new LinkedHashSet<>();

            for (Record rec : answerRecords) {
                if (!activeOwner.equals(rec.getName())) {
                    continue;
                }
                if (rec instanceof ARecord a && expectedType == Type.A) {
                    matchingAddresses.add(a.getAddress());
                } else if (rec instanceof AAAARecord aaaa && expectedType == Type.AAAA) {
                    matchingAddresses.add(aaaa.getAddress());
                } else if (rec instanceof CNAMERecord cname) {
                    matchingCnames.add(anchorTarget(cname.getTarget(), originalHost));
                }
            }

            if (matchingCnames.size() > 1) {
                throw new UnknownHostException("Multiple conflicting CNAME records for " + activeOwner);
            }
            if (!matchingAddresses.isEmpty() && !matchingCnames.isEmpty()) {
                throw new UnknownHostException("Conflicting CNAME and address records for " + activeOwner);
            }
            if (!matchingAddresses.isEmpty()) {
                return new FamilyOutcome(matchingAddresses, null);
            }
            if (matchingCnames.isEmpty()) {
                // Only return a CNAME hop target if we followed at least one CNAME in this packet
                return new FamilyOutcome(List.of(), activeOwner.equals(expectedOwner) ? null : activeOwner);
            }

            Name nextTarget = matchingCnames.iterator().next();
            if (!inPacketVisited.add(nextTarget)) {
                throw new UnknownHostException("DNS CNAME loop detected for host: " + originalHost);
            }
            if (step == MAX_CNAME_HOPS) {
                throw new UnknownHostException(
                        "DNS CNAME chain exceeded maximum depth (" + MAX_CNAME_HOPS + ") for host: " + originalHost);
            }
            activeOwner = nextTarget;
        }

        throw new UnknownHostException("DNS CNAME chain exceeded maximum depth (" + MAX_CNAME_HOPS + ") for host: " + originalHost);
    }

    @PreDestroy
    @Override
    public void close() {
        if (ownsExecutor) {
            executor.shutdownNow();
            try {
                if (!executor.awaitTermination(SHUTDOWN_AWAIT_SECONDS, TimeUnit.SECONDS)) {
                    log.warn("DnsJavaResolverGateway executor did not terminate within {}s", SHUTDOWN_AWAIT_SECONDS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private record FamilyOutcome(List<InetAddress> addresses, Name cnameTarget) {}

    private record HopMessages(Message respA, Message respAAAA) {}

    private static final class DnsHopLifecycle {
        private final String asciiHost;
        private final ExecutionControl executionControl;
        private final LifecycleProbe probe;
        private final Object gateLock = new Object();
        private final AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        private final CompletableFuture<Void> combined = new CompletableFuture<>();

        private boolean aborted;
        private boolean cancelledByExecution;
        private FutureTask<CompletableFuture<Message>> taskA;
        private FutureTask<CompletableFuture<Message>> taskAAAA;
        private CompletableFuture<Message> handleA;
        private CompletableFuture<Message> handleAAAA;

        DnsHopLifecycle(String asciiHost, ExecutionControl executionControl, LifecycleProbe probe) {
            this.asciiHost = asciiHost;
            this.executionControl = executionControl;
            this.probe = probe;
        }

        FutureTask<CompletableFuture<Message>> submitQuery(
                boolean isA,
                Message query,
                Duration hopTimeout,
                ExecutorService executor,
                AsyncDnsExchange exchange) throws UnknownHostException, InterruptedException {
            probe.beforeTaskSubmit(isA);
            if (executionControl.isExpired() || executionControl.isCancelled()) {
                throw DnsResolutionException.cancelled(
                        asciiHost, executionControl.cancellationReason().orElse(null));
            }
            ResourceSnapshot rejectedSibling = null;
            DnsResolutionException rejectionFailure = null;
            boolean expiredObserved = false;
            FutureTask<CompletableFuture<Message>> task;
            synchronized (gateLock) {
                if (executionControl.isCancelled() || isDeadlineElapsedSideEffectFree(executionControl)) {
                    expiredObserved = true;
                } else if (aborted) {
                    Throwable recorded = firstFailure.get();
                    if (recorded != null) {
                        throw rethrowClassified(recorded);
                    }
                    throw DnsResolutionException.cancelled(
                            asciiHost, executionControl.cancellationReason().orElse(null));
                } else {
                    task = new FutureTask<>(
                            () -> executeQueryTask(isA, query, hopTimeout, executor, exchange));
                    if (isA) {
                        taskA = task;
                    } else {
                        taskAAAA = task;
                    }
                    probe.afterTaskPublishBeforeExecute(isA);
                    try {
                        executor.execute(task);
                        return task;
                    } catch (RejectedExecutionException ex) {
                        rejectionFailure = new DnsResolutionException(
                                FailureReason.TEMPORARY_FAILURE,
                                "DNS executor rejected query for host: " + asciiHost,
                                ex);
                        firstFailure.compareAndSet(null, rejectionFailure);
                        aborted = true;
                        rejectedSibling = snapshotSiblingLocked(isA);
                    }
                }
            }
            if (expiredObserved) {
                executionControl.isExpired();
                throw DnsResolutionException.cancelled(
                        asciiHost, executionControl.cancellationReason().orElse(null));
            }
            rejectedSibling.cancel();
            combined.completeExceptionally(firstFailure.get());
            throw rejectionFailure;
        }

        private CompletableFuture<Message> executeQueryTask(
                boolean isA,
                Message query,
                Duration hopTimeout,
                ExecutorService executor,
                AsyncDnsExchange exchange) throws UnknownHostException, InterruptedException {
            probe.beforeTaskStartGate(isA);
            if (executionControl.isExpired() || executionControl.isCancelled()) {
                throw DnsResolutionException.cancelled(
                        asciiHost, executionControl.cancellationReason().orElse(null));
            }
            CompletableFuture<Message> handle = null;
            boolean expiredObserved = false;
            synchronized (gateLock) {
                if (executionControl.isCancelled() || isDeadlineElapsedSideEffectFree(executionControl)) {
                    expiredObserved = true;
                } else if (aborted) {
                    Throwable recorded = firstFailure.get();
                    if (recorded != null) {
                        throw rethrowClassified(recorded);
                    }
                    throw DnsResolutionException.cancelled(
                            asciiHost, executionControl.cancellationReason().orElse(null));
                } else {
                    CompletionStage<Message> stage = exchange.sendAsync(query, hopTimeout, executor);
                    if (!(stage instanceof CompletableFuture<?> rawFuture)) {
                        throw new DnsResolutionException(
                                FailureReason.TEMPORARY_FAILURE,
                                "Unexpected DNS stage type: " + (stage == null ? "null" : stage.getClass().getName()));
                    }
                    @SuppressWarnings("unchecked")
                    CompletableFuture<Message> typedHandle = (CompletableFuture<Message>) rawFuture;
                    handle = typedHandle;
                    probe.beforeHandlePublish(isA);
                    if (isA) {
                        handleA = handle;
                    } else {
                        handleAAAA = handle;
                    }
                }
            }
            if (expiredObserved) {
                executionControl.isExpired();
                throw DnsResolutionException.cancelled(
                        asciiHost, executionControl.cancellationReason().orElse(null));
            }
            handle.whenComplete((msg, err) -> {
                if (err != null) {
                    onHandleFailed(isA, err);
                }
            });
            return handle;
        }

        private static boolean isDeadlineElapsedSideEffectFree(ExecutionControl control) {
            OptionalLong deadline = control.deadlineNanos();
            return deadline.isPresent() && (deadline.getAsLong() - System.nanoTime()) <= 0L;
        }

        CompletableFuture<Message> awaitTaskHandle(
                FutureTask<CompletableFuture<Message>> task,
                long overallDeadlineNanos) throws UnknownHostException, InterruptedException {
            while (true) {
                long remaining = overallDeadlineNanos - System.nanoTime();
                if (remaining <= 0L) {
                    if (executionControl.isExpired() || executionControl.isCancelled()) {
                        abortForExecutionCancellation();
                        throw DnsResolutionException.cancelled(
                                asciiHost, executionControl.cancellationReason().orElse(null));
                    }
                    abortForTimeout();
                    throw new DnsResolutionException(
                            FailureReason.TIMEOUT, "DNS resolution timed out for host: " + asciiHost);
                }
                try {
                    return task.get(remaining, TimeUnit.NANOSECONDS);
                } catch (TimeoutException ex) {
                    if (executionControl.isExpired() || executionControl.isCancelled()) {
                        abortForExecutionCancellation();
                        throw DnsResolutionException.cancelled(
                                asciiHost, executionControl.cancellationReason().orElse(null));
                    }
                    if ((overallDeadlineNanos - System.nanoTime()) > 0L) {
                        continue;
                    }
                    abortForTimeout();
                    DnsResolutionException timeoutEx = new DnsResolutionException(
                            FailureReason.TIMEOUT, "DNS resolution timed out for host: " + asciiHost, ex);
                    throw timeoutEx;
                } catch (InterruptedException ex) {
                    abortForExecutionCancellation();
                    Thread.currentThread().interrupt();
                    throw ex;
                } catch (CancellationException ex) {
                    if (executionControl.isCancelled()) {
                        throw DnsResolutionException.cancelled(
                                asciiHost, executionControl.cancellationReason().orElse(null));
                    }
                    Throwable recorded = firstFailure.get();
                    if (recorded != null) {
                        throw rethrowClassified(recorded);
                    }
                    throw DnsResolutionException.cancelled(
                            asciiHost, executionControl.cancellationReason().orElse(null));
                } catch (ExecutionException ex) {
                    if (executionControl.isExpired() || executionControl.isCancelled()) {
                        abortForExecutionCancellation();
                        throw DnsResolutionException.cancelled(
                                asciiHost, executionControl.cancellationReason().orElse(null));
                    }
                    Throwable recorded = firstFailure.get();
                    if (recorded != null) {
                        throw rethrowClassified(recorded);
                    }
                    Throwable cause = unwrapCause(ex);
                    firstFailure.compareAndSet(null, cause);
                    boolean isTaskA = task == taskA;
                    ResourceSnapshot sibling = null;
                    synchronized (gateLock) {
                        if (!cancelledByExecution) {
                            aborted = true;
                            sibling = snapshotSiblingLocked(isTaskA);
                        }
                    }
                    if (sibling != null) {
                        sibling.cancel();
                    }
                    combined.completeExceptionally(firstFailure.get());
                    throw rethrowClassified(cause);
                }
            }
        }

        void awaitCombined(
                CompletableFuture<Message> a,
                CompletableFuture<Message> b,
                long overallDeadlineNanos) throws UnknownHostException, InterruptedException {
            CompletableFuture.allOf(a, b).whenComplete((v, err) -> {
                if (err == null) {
                    combined.complete(null);
                }
            });
            while (true) {
                long remaining = overallDeadlineNanos - System.nanoTime();
                if (remaining <= 0L) {
                    if (executionControl.isExpired() || executionControl.isCancelled()) {
                        abortForExecutionCancellation();
                        throw DnsResolutionException.cancelled(
                                asciiHost, executionControl.cancellationReason().orElse(null));
                    }
                    abortForTimeout();
                    throw new DnsResolutionException(
                            FailureReason.TIMEOUT, "DNS resolution timed out for host: " + asciiHost);
                }
                try {
                    combined.get(remaining, TimeUnit.NANOSECONDS);
                    return;
                } catch (TimeoutException ex) {
                    if (executionControl.isExpired() || executionControl.isCancelled()) {
                        abortForExecutionCancellation();
                        throw DnsResolutionException.cancelled(
                                asciiHost, executionControl.cancellationReason().orElse(null));
                    }
                    if ((overallDeadlineNanos - System.nanoTime()) > 0L) {
                        continue;
                    }
                    abortForTimeout();
                    throw new DnsResolutionException(
                            FailureReason.TIMEOUT, "DNS resolution timed out for host: " + asciiHost, ex);
                } catch (InterruptedException ex) {
                    abortForExecutionCancellation();
                    Thread.currentThread().interrupt();
                    throw ex;
                } catch (CancellationException ex) {
                    if (executionControl.isCancelled()) {
                        throw DnsResolutionException.cancelled(
                                asciiHost, executionControl.cancellationReason().orElse(null));
                    }
                    Throwable recorded = firstFailure.get();
                    if (recorded != null) {
                        throw rethrowClassified(recorded);
                    }
                    throw DnsResolutionException.cancelled(
                            asciiHost, executionControl.cancellationReason().orElse(null));
                } catch (ExecutionException ex) {
                    if (executionControl.isExpired() || executionControl.isCancelled()) {
                        abortForExecutionCancellation();
                        throw DnsResolutionException.cancelled(
                                asciiHost, executionControl.cancellationReason().orElse(null));
                    }
                    Throwable recorded = firstFailure.get();
                    Throwable cause = recorded != null ? recorded : unwrapCause(ex);
                    throw rethrowClassified(cause);
                }
            }
        }

        private void onHandleFailed(boolean failedIsA, Throwable rawErr) {
            if (executionControl.isCancelled()) {
                abortForExecutionCancellation();
                return;
            }
            Throwable cause = unwrapCause(rawErr);
            firstFailure.compareAndSet(null, cause);
            ResourceSnapshot sibling = null;
            synchronized (gateLock) {
                if (cancelledByExecution) {
                    return;
                }
                aborted = true;
                sibling = snapshotSiblingLocked(failedIsA);
            }
            sibling.cancel();
            combined.completeExceptionally(firstFailure.get());
        }

        void abortForExecutionCancellation() {
            FutureTask<?> tA;
            FutureTask<?> tAAAA;
            CompletableFuture<?> hA;
            CompletableFuture<?> hAAAA;
            synchronized (gateLock) {
                cancelledByExecution = true;
                aborted = true;
                tA = taskA;
                tAAAA = taskAAAA;
                hA = handleA;
                hAAAA = handleAAAA;
            }
            cancelAll(tA, tAAAA, hA, hAAAA);
            combined.cancel(true);
        }

        private void abortForTimeout() {
            FutureTask<?> tA;
            FutureTask<?> tAAAA;
            CompletableFuture<?> hA;
            CompletableFuture<?> hAAAA;
            synchronized (gateLock) {
                aborted = true;
                tA = taskA;
                tAAAA = taskAAAA;
                hA = handleA;
                hAAAA = handleAAAA;
            }
            cancelAll(tA, tAAAA, hA, hAAAA);
            combined.cancel(true);
        }

        private ResourceSnapshot snapshotSiblingLocked(boolean failedIsA) {
            FutureTask<?> siblingTask = failedIsA ? taskAAAA : taskA;
            CompletableFuture<?> siblingHandle = failedIsA ? handleAAAA : handleA;
            return new ResourceSnapshot(siblingTask, siblingHandle);
        }

        private record ResourceSnapshot(FutureTask<?> task, CompletableFuture<?> handle) {
            void cancel() {
                if (task != null) {
                    task.cancel(true);
                }
                if (handle != null) {
                    handle.cancel(true);
                }
            }
        }

        private static void cancelAll(
                FutureTask<?> tA,
                FutureTask<?> tAAAA,
                CompletableFuture<?> hA,
                CompletableFuture<?> hAAAA) {
            if (tA != null) {
                tA.cancel(true);
            }
            if (tAAAA != null) {
                tAAAA.cancel(true);
            }
            if (hA != null) {
                hA.cancel(true);
            }
            if (hAAAA != null) {
                hAAAA.cancel(true);
            }
        }

        void cleanup() {
            FutureTask<?> tA;
            FutureTask<?> tAAAA;
            CompletableFuture<?> hA;
            CompletableFuture<?> hAAAA;
            synchronized (gateLock) {
                tA = taskA;
                tAAAA = taskAAAA;
                hA = handleA;
                hAAAA = handleAAAA;
                taskA = null;
                taskAAAA = null;
                handleA = null;
                handleAAAA = null;
            }
            cancelAll(tA, tAAAA, hA, hAAAA);
        }

        private DnsResolutionException rethrowClassified(Throwable cause)
                throws UnknownHostException, InterruptedException {
            if (cause instanceof InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw ie;
            }
            if (cause instanceof DnsResolutionException dre) {
                throw dre;
            }
            if (cause instanceof UnknownHostException uhe) {
                throw new DnsResolutionException(
                        FailureReason.TEMPORARY_FAILURE, "DNS resolution failed for host: " + asciiHost, uhe);
            }
            throw new DnsResolutionException(
                    FailureReason.TEMPORARY_FAILURE, "DNS resolution failed for host: " + asciiHost, cause);
        }

        private static Throwable unwrapCause(Throwable err) {
            Throwable cursor = err;
            while ((cursor instanceof CompletionException || cursor instanceof ExecutionException)
                    && cursor.getCause() != null) {
                cursor = cursor.getCause();
            }
            return cursor;
        }
    }
}
