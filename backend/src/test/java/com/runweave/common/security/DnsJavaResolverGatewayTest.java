package com.runweave.common.security;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.xbill.DNS.AAAARecord;
import org.xbill.DNS.ARecord;
import org.xbill.DNS.CNAMERecord;
import org.xbill.DNS.DClass;
import org.xbill.DNS.Flags;
import org.xbill.DNS.Message;
import org.xbill.DNS.Name;
import org.xbill.DNS.Rcode;
import org.xbill.DNS.Record;
import org.xbill.DNS.Section;
import org.xbill.DNS.Type;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DnsJavaResolverGatewayTest {

    private final ThreadPoolExecutor executor = new ThreadPoolExecutor(
            2, 4, 10, TimeUnit.SECONDS, new ArrayBlockingQueue<>(32));

    @AfterEach
    void tearDown() {
        executor.shutdownNow();
    }

    @Test
    void acceptsAOnlyWithAaaaNodataAndAaaaOnlyWithANodata() throws Exception {
        InetAddress ipv4 = InetAddress.getByName("93.184.216.34");
        DnsJavaResolverGateway aOnlyGateway = new DnsJavaResolverGateway(executor, (query, timeout, ex) -> {
            Message resp = newResponse(query, Rcode.NOERROR);
            if (query.getQuestion().getType() == Type.A) {
                resp.addRecord(new ARecord(query.getQuestion().getName(), DClass.IN, 60, ipv4), Section.ANSWER);
            }
            return CompletableFuture.completedFuture(resp);
        }, false);

        assertThat(aOnlyGateway.resolveAll("example.com", Duration.ofSeconds(1))).containsExactly(ipv4);

        InetAddress ipv6 = InetAddress.getByName("2606:2800:220:1:248:1893:25c8:1946");
        DnsJavaResolverGateway aaaaOnlyGateway = new DnsJavaResolverGateway(executor, (query, timeout, ex) -> {
            Message resp = newResponse(query, Rcode.NOERROR);
            if (query.getQuestion().getType() == Type.AAAA) {
                resp.addRecord(new AAAARecord(query.getQuestion().getName(), DClass.IN, 60, ipv6), Section.ANSWER);
            }
            return CompletableFuture.completedFuture(resp);
        }, false);

        assertThat(aaaaOnlyGateway.resolveAll("example.com", Duration.ofSeconds(1))).containsExactly(ipv6);
    }

    @Test
    void rejectsNodataBothNxdomainServfailAndTimeout() {
        DnsJavaResolverGateway nodata = new DnsJavaResolverGateway(executor, (query, timeout, ex) ->
                CompletableFuture.completedFuture(newResponse(query, Rcode.NOERROR)), false);
        assertThatThrownBy(() -> nodata.resolveAll("empty.example", Duration.ofSeconds(1)))
                .isInstanceOf(UnknownHostException.class);

        DnsJavaResolverGateway nxdomain = new DnsJavaResolverGateway(executor, (query, timeout, ex) ->
                CompletableFuture.completedFuture(newResponse(query, Rcode.NXDOMAIN)), false);
        assertThatThrownBy(() -> nxdomain.resolveAll("missing.example", Duration.ofSeconds(1)))
                .isInstanceOf(UnknownHostException.class);

        DnsJavaResolverGateway servfail = new DnsJavaResolverGateway(executor, (query, timeout, ex) ->
                CompletableFuture.completedFuture(newResponse(query, Rcode.SERVFAIL)), false);
        assertThatThrownBy(() -> servfail.resolveAll("broken.example", Duration.ofSeconds(1)))
                .isInstanceOf(UnknownHostException.class);

        DnsJavaResolverGateway timeoutGateway = new DnsJavaResolverGateway(executor, (query, timeout, ex) ->
                new CompletableFuture<>(), false);
        assertThatThrownBy(() -> timeoutGateway.resolveAll("slow.example", Duration.ofMillis(40)))
                .isInstanceOf(UnknownHostException.class)
                .hasMessageContaining("timed out");
    }

    @Test
    void enforcesCnameDepthLimitAndCombinedAddressLimit() throws Exception {
        InetAddress pub = InetAddress.getByName("93.184.216.34");
        DnsJavaResolverGateway cnameChainGateway = new DnsJavaResolverGateway(executor, (query, timeout, ex) -> {
            Message resp = newResponse(query, Rcode.NOERROR);
            String qname = query.getQuestion().getName().toString(true);
            if (qname.startsWith("hop")) {
                int hop = Integer.parseInt(qname.substring(3, qname.indexOf('.')));
                if (hop < 6) {
                    resp.addRecord(new CNAMERecord(
                            query.getQuestion().getName(),
                            DClass.IN,
                            60,
                            Name.fromConstantString("hop" + (hop + 1) + ".example.")), Section.ANSWER);
                    return CompletableFuture.completedFuture(resp);
                }
                if (query.getQuestion().getType() == Type.A) {
                    resp.addRecord(new ARecord(query.getQuestion().getName(), DClass.IN, 60, pub), Section.ANSWER);
                }
            }
            return CompletableFuture.completedFuture(resp);
        }, false);

        // hop1 -> hop2 -> ... -> hop6 is 5 CNAME hops: succeeds
        assertThat(cnameChainGateway.resolveAll("hop1.example", Duration.ofSeconds(1))).containsExactly(pub);
        // hop0 -> hop1 -> ... -> hop6 is 6 CNAME hops: rejected
        assertThatThrownBy(() -> cnameChainGateway.resolveAll("hop0.example", Duration.ofSeconds(1)))
                .isInstanceOf(UnknownHostException.class)
                .hasMessageContaining("CNAME");

        // > 16 combined addresses rejected
        DnsJavaResolverGateway tooManyGateway = new DnsJavaResolverGateway(executor, (query, timeout, ex) -> {
            Message resp = newResponse(query, Rcode.NOERROR);
            if (query.getQuestion().getType() == Type.A) {
                for (int i = 1; i <= 17; i++) {
                    resp.addRecord(new ARecord(query.getQuestion().getName(), DClass.IN, 60,
                            InetAddress.getByName("93.184.216." + i)), Section.ANSWER);
                }
            }
            return CompletableFuture.completedFuture(resp);
        }, false);

        assertThatThrownBy(() -> tooManyGateway.resolveAll("many.example", Duration.ofSeconds(1)))
                .isInstanceOf(UnknownHostException.class)
                .hasMessageContaining("maximum combined address count");
    }

    @Test
    void repeatedTimeoutAndCancellationCleansUpPendingFuturesWithoutLeaks() {
        AtomicInteger cancelledCount = new AtomicInteger();
        DnsJavaResolverGateway slowGateway = new DnsJavaResolverGateway(executor, (query, timeout, ex) -> {
            CompletableFuture<Message> f = new CompletableFuture<>();
            f.whenComplete((msg, err) -> {
                if (f.isCancelled()) {
                    cancelledCount.incrementAndGet();
                }
            });
            return f;
        }, false);

        for (int i = 0; i < 20; i++) {
            assertThatThrownBy(() -> slowGateway.resolveAll("hang.example", Duration.ofMillis(15)))
                    .isInstanceOf(UnknownHostException.class);
        }

        assertThat(cancelledCount.get()).isEqualTo(40);
        assertThat(executor.getActiveCount()).isZero();
    }

    @Test
    void validatesAnswerOwnerNamesAndRejectsUnexpectedOwnersAndMismatchedQuestions() throws Exception {
        InetAddress expectedIp = InetAddress.getByName("93.184.216.34");
        InetAddress rogueIp = InetAddress.getByName("127.0.0.1");

        // In-packet CNAME followed by expected A record + unrelated rogue A record (ignored)
        DnsJavaResolverGateway inPacketCnameWithRogue = new DnsJavaResolverGateway(executor, (query, timeout, ex) -> {
            Message resp = newResponse(query, Rcode.NOERROR);
            if (query.getQuestion().getType() == Type.A) {
                resp.addRecord(new CNAMERecord(
                        query.getQuestion().getName(),
                        DClass.IN,
                        60,
                        Name.fromConstantString("target.example.")), Section.ANSWER);
                resp.addRecord(new ARecord(
                        Name.fromConstantString("rogue.attacker.example."),
                        DClass.IN,
                        60,
                        rogueIp), Section.ANSWER);
                resp.addRecord(new ARecord(
                        Name.fromConstantString("target.example."),
                        DClass.IN,
                        60,
                        expectedIp), Section.ANSWER);
            }
            return CompletableFuture.completedFuture(resp);
        }, false);
        assertThat(inPacketCnameWithRogue.resolveAll("alias.example", Duration.ofSeconds(1)))
                .containsExactly(expectedIp);

        // Answer contains only an A record for an unexpected owner name -> rejected
        DnsJavaResolverGateway unexpectedOwnerOnly = new DnsJavaResolverGateway(executor, (query, timeout, ex) -> {
            Message resp = newResponse(query, Rcode.NOERROR);
            if (query.getQuestion().getType() == Type.A) {
                resp.addRecord(new ARecord(
                        Name.fromConstantString("other.example."),
                        DClass.IN,
                        60,
                        expectedIp), Section.ANSWER);
            }
            return CompletableFuture.completedFuture(resp);
        }, false);
        assertThatThrownBy(() -> unexpectedOwnerOnly.resolveAll("wanted.example", Duration.ofSeconds(1)))
                .isInstanceOf(UnknownHostException.class);

        // Mismatched DNS question -> rejected
        DnsJavaResolverGateway mismatchedQuestion = new DnsJavaResolverGateway(executor, (query, timeout, ex) -> {
            Message resp = new Message(query.getHeader().getID());
            resp.getHeader().setFlag(Flags.QR);
            resp.getHeader().setRcode(Rcode.NOERROR);
            resp.addRecord(Record.newRecord(Name.fromConstantString("wrong.example."), Type.A, DClass.IN),
                    Section.QUESTION);
            return CompletableFuture.completedFuture(resp);
        }, false);
        assertThatThrownBy(() -> mismatchedQuestion.resolveAll("wanted.example", Duration.ofSeconds(1)))
                .isInstanceOf(UnknownHostException.class)
                .hasMessageContaining("question mismatch");
    }

    @Test
    void rejectsConflictingCnamesAndDetectsCnameLoopsImmediately() {
        // Conflicting CNAME records in same answer
        DnsJavaResolverGateway conflictingCnames = new DnsJavaResolverGateway(executor, (query, timeout, ex) -> {
            Message resp = newResponse(query, Rcode.NOERROR);
            if (query.getQuestion().getType() == Type.A) {
                resp.addRecord(new CNAMERecord(query.getQuestion().getName(), DClass.IN, 60,
                        Name.fromConstantString("one.example.")), Section.ANSWER);
                resp.addRecord(new CNAMERecord(query.getQuestion().getName(), DClass.IN, 60,
                        Name.fromConstantString("two.example.")), Section.ANSWER);
            }
            return CompletableFuture.completedFuture(resp);
        }, false);
        assertThatThrownBy(() -> conflictingCnames.resolveAll("conflict.example", Duration.ofSeconds(1)))
                .isInstanceOf(UnknownHostException.class)
                .hasMessageContaining("conflicting CNAME");

        // A -> B -> A loop (2 hops, must fail immediately as loop rather than waiting for 5 hops)
        AtomicInteger queriesSentAbA = new AtomicInteger();
        DnsJavaResolverGateway loopAbA = new DnsJavaResolverGateway(executor, (query, timeout, ex) -> {
            queriesSentAbA.incrementAndGet();
            Message resp = newResponse(query, Rcode.NOERROR);
            String qname = query.getQuestion().getName().toString(true);
            String next = "a.example".equals(qname) ? "b.example." : "a.example.";
            resp.addRecord(new CNAMERecord(query.getQuestion().getName(), DClass.IN, 60,
                    Name.fromConstantString(next)), Section.ANSWER);
            return CompletableFuture.completedFuture(resp);
        }, false);
        assertThatThrownBy(() -> loopAbA.resolveAll("a.example", Duration.ofSeconds(1)))
                .isInstanceOf(UnknownHostException.class)
                .hasMessageContaining("loop");
        assertThat(queriesSentAbA.get()).isEqualTo(4); // 2 hops (a.example, b.example) * 2 families

        // A -> B -> C -> B loop
        AtomicInteger queriesSentAbcB = new AtomicInteger();
        DnsJavaResolverGateway loopAbcB = new DnsJavaResolverGateway(executor, (query, timeout, ex) -> {
            queriesSentAbcB.incrementAndGet();
            Message resp = newResponse(query, Rcode.NOERROR);
            String qname = query.getQuestion().getName().toString(true);
            String next = switch (qname) {
                case "a.example" -> "b.example.";
                case "b.example" -> "c.example.";
                default -> "b.example.";
            };
            resp.addRecord(new CNAMERecord(query.getQuestion().getName(), DClass.IN, 60,
                    Name.fromConstantString(next)), Section.ANSWER);
            return CompletableFuture.completedFuture(resp);
        }, false);
        assertThatThrownBy(() -> loopAbcB.resolveAll("a.example", Duration.ofSeconds(1)))
                .isInstanceOf(UnknownHostException.class)
                .hasMessageContaining("loop");
        assertThat(queriesSentAbcB.get()).isEqualTo(6); // 3 hops (a, b, c) * 2 families
    }

    @Test
    void ownedExecutorShutsDownCleanlyWithinBoundedTimeout() {
        ThreadPoolExecutor owned = new ThreadPoolExecutor(1, 2, 10, TimeUnit.SECONDS, new ArrayBlockingQueue<>(8));
        owned.submit(() -> {
            try {
                Thread.sleep(5_000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        });
        DnsJavaResolverGateway gateway = new DnsJavaResolverGateway(owned, (q, t, e) -> new CompletableFuture<>(), true);
        gateway.close();
        assertThat(owned.isShutdown()).isTrue();
        assertThat(owned.isTerminated()).isTrue();
    }

    private static Message newResponse(Message query, int rcode) {
        Message resp = new Message(query.getHeader().getID());
        resp.getHeader().setFlag(Flags.QR);
        resp.getHeader().setRcode(rcode);
        resp.addRecord(query.getQuestion(), Section.QUESTION);
        return resp;
    }
}
