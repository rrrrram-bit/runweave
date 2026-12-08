package com.runweave.common.security;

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
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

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

    private final ExecutorService executor;
    private final AsyncDnsExchange exchange;
    private final boolean ownsExecutor;

    public DnsJavaResolverGateway() {
        this(createBoundedExecutor(), DnsJavaResolverGateway::defaultSendAsync, true);
    }

    DnsJavaResolverGateway(ExecutorService executor, AsyncDnsExchange exchange, boolean ownsExecutor) {
        this.executor = Objects.requireNonNull(executor, "executor must not be null");
        this.exchange = Objects.requireNonNull(exchange, "exchange must not be null");
        this.ownsExecutor = ownsExecutor;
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
        if (asciiHost == null || asciiHost.isBlank()) {
            throw new UnknownHostException("Hostname must not be blank");
        }
        Duration effectiveBudget = (timeout == null || timeout.isZero() || timeout.isNegative())
                ? DEFAULT_QUERY_TIMEOUT
                : (timeout.compareTo(DEFAULT_QUERY_TIMEOUT) > 0 ? DEFAULT_QUERY_TIMEOUT : timeout);

        long deadlineNanos = System.nanoTime() + effectiveBudget.toNanos();
        Name currentName = toRootAnchoredName(asciiHost);
        Set<Name> visitedNames = new HashSet<>();
        visitedNames.add(currentName);

        Set<InetAddress> collected = new LinkedHashSet<>();
        for (int hop = 0; hop <= MAX_CNAME_HOPS; hop++) {
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0) {
                throw new UnknownHostException("DNS resolution timed out for host: " + asciiHost);
            }
            Duration hopTimeout = Duration.ofNanos(remainingNanos);

            Message queryA = Message.newQuery(Record.newRecord(currentName, Type.A, DClass.IN));
            Message queryAAAA = Message.newQuery(Record.newRecord(currentName, Type.AAAA, DClass.IN));

            CompletableFuture<Message> futureA = exchange.sendAsync(queryA, hopTimeout, executor).toCompletableFuture();
            CompletableFuture<Message> futureAAAA = exchange.sendAsync(queryAAAA, hopTimeout, executor).toCompletableFuture();

            Message respA;
            Message respAAAA;
            try {
                CompletableFuture<Void> combined = CompletableFuture.allOf(futureA, futureAAAA);
                combined.get(remainingNanos, TimeUnit.NANOSECONDS);
                respA = futureA.join();
                respAAAA = futureAAAA.join();
            } catch (InterruptedException e) {
                futureA.cancel(true);
                futureAAAA.cancel(true);
                Thread.currentThread().interrupt();
                UnknownHostException uhe = new UnknownHostException("DNS resolution interrupted for host: " + asciiHost);
                uhe.initCause(e);
                throw uhe;
            } catch (TimeoutException e) {
                futureA.cancel(true);
                futureAAAA.cancel(true);
                UnknownHostException uhe = new UnknownHostException("DNS resolution timed out for host: " + asciiHost);
                uhe.initCause(e);
                throw uhe;
            } catch (ExecutionException e) {
                futureA.cancel(true);
                futureAAAA.cancel(true);
                UnknownHostException uhe = new UnknownHostException("DNS resolution failed for host: " + asciiHost);
                uhe.initCause(e.getCause());
                throw uhe;
            }

            FamilyOutcome outcomeA = extractFamily(respA, currentName, Type.A, asciiHost, visitedNames);
            FamilyOutcome outcomeAAAA = extractFamily(respAAAA, currentName, Type.AAAA, asciiHost, visitedNames);

            collected.addAll(outcomeA.addresses());
            collected.addAll(outcomeAAAA.addresses());

            if (collected.size() > MAX_COMBINED_ADDRESSES) {
                throw new UnknownHostException(
                        "DNS response exceeded maximum combined address count (" + MAX_COMBINED_ADDRESSES + ") for: " + asciiHost);
            }

            if (!collected.isEmpty()) {
                return List.copyOf(collected);
            }

            Name cnameFromA = outcomeA.cnameTarget();
            Name cnameFromAAAA = outcomeAAAA.cnameTarget();
            if (cnameFromA != null && cnameFromAAAA != null && !cnameFromA.equals(cnameFromAAAA)) {
                throw new UnknownHostException("Conflicting CNAME targets across A and AAAA responses for: " + asciiHost);
            }
            Name nextCname = cnameFromA != null ? cnameFromA : cnameFromAAAA;
            if (nextCname == null) {
                throw new UnknownHostException("No usable A or AAAA records found for host: " + asciiHost);
            }
            if (!visitedNames.add(nextCname)) {
                throw new UnknownHostException("DNS CNAME loop detected for host: " + asciiHost);
            }
            if (hop == MAX_CNAME_HOPS) {
                throw new UnknownHostException(
                        "DNS CNAME chain exceeded maximum depth (" + MAX_CNAME_HOPS + ") for host: " + asciiHost);
            }
            currentName = nextCname;
        }

        throw new UnknownHostException("DNS resolution failed for host: " + asciiHost);
    }

    private static Name toRootAnchoredName(String asciiHost) throws UnknownHostException {
        try {
            String normalized = asciiHost.endsWith(".") ? asciiHost : asciiHost + ".";
            return Name.fromString(normalized, Name.root);
        } catch (TextParseException e) {
            UnknownHostException uhe = new UnknownHostException("Invalid DNS hostname: " + asciiHost);
            uhe.initCause(e);
            throw uhe;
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
            throw new UnknownHostException("DNS NXDOMAIN for host: " + originalHost);
        }
        if (rcode != Rcode.NOERROR) {
            throw new UnknownHostException("DNS query failed with rcode " + Rcode.string(rcode) + " for host: " + originalHost);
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
}
