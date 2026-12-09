package com.runweave.common.security;

import com.runweave.common.security.DnsResolutionException.FailureReason;
import com.runweave.worker.handler.CancellationReason;
import com.runweave.worker.handler.ExecutionControl;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.xbill.DNS.AAAARecord;
import org.xbill.DNS.ARecord;
import org.xbill.DNS.DClass;
import org.xbill.DNS.Flags;
import org.xbill.DNS.Message;
import org.xbill.DNS.Rcode;
import org.xbill.DNS.Section;
import org.xbill.DNS.Type;

import java.net.InetAddress;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DnsJavaResolverGatewayCancellationTest {

    private final ThreadPoolExecutor executor = new ThreadPoolExecutor(
            2, 4, 10, TimeUnit.SECONDS, new ArrayBlockingQueue<>(32));

    @AfterEach
    void tearDown() {
        executor.shutdownNow();
    }

    private static Message newResponse(Message query, int rcode) {
        Message resp = new Message(query.getHeader().getID());
        resp.getHeader().setFlag(Flags.QR);
        resp.getHeader().setRcode(rcode);
        resp.addRecord(query.getQuestion(), Section.QUESTION);
        return resp;
    }

    @Test
    void rejectsAlreadyCancelledAndAlreadyExpiredExecutionsBeforeDnsSubmission() {
        AtomicInteger dnsCalls = new AtomicInteger();
        DnsJavaResolverGateway gateway = new DnsJavaResolverGateway(executor, (q, t, ex) -> {
            dnsCalls.incrementAndGet();
            return new CompletableFuture<>();
        }, false);

        ExecutionControl preCancelled = ExecutionControl.unbounded();
        preCancelled.cancel(CancellationReason.EXPLICIT_CANCELLATION);
        assertThatThrownBy(() -> gateway.resolveAll("example.com", Duration.ofSeconds(1), preCancelled))
                .isInstanceOf(DnsResolutionException.class)
                .satisfies(ex -> {
                    DnsResolutionException dre = (DnsResolutionException) ex;
                    assertThat(dre.getFailureReason()).isEqualTo(FailureReason.CANCELLED);
                    assertThat(dre.getCancellationReason()).isEqualTo(CancellationReason.EXPLICIT_CANCELLATION);
                });

        ExecutionControl preExpired = ExecutionControl.withDeadlineNanos(System.nanoTime() - 1_000L);
        assertThatThrownBy(() -> gateway.resolveAll("example.com", Duration.ofSeconds(1), preExpired))
                .isInstanceOf(DnsResolutionException.class)
                .satisfies(ex -> {
                    DnsResolutionException dre = (DnsResolutionException) ex;
                    assertThat(dre.getFailureReason()).isEqualTo(FailureReason.CANCELLED);
                    assertThat(dre.getCancellationReason()).isEqualTo(CancellationReason.DEADLINE_EXCEEDED);
                });

        assertThat(dnsCalls.get()).isZero();
    }

    @Test
    void cancelsUnderlyingFuturesOnExplicitParentShutdownLeaseLossAndDeadlineExpiry() throws Exception {
        for (CancellationReason reason : List.of(
                CancellationReason.EXPLICIT_CANCELLATION,
                CancellationReason.WORKER_SHUTDOWN,
                CancellationReason.LEASE_LOST)) {
            CountDownLatch bothSubmitted = new CountDownLatch(2);
            CountDownLatch bothCancelled = new CountDownLatch(2);
            DnsJavaResolverGateway gateway = new DnsJavaResolverGateway(executor, (q, t, ex) -> {
                CompletableFuture<Message> f = new CompletableFuture<>();
                f.whenComplete((msg, err) -> {
                    if (f.isCancelled()) {
                        bothCancelled.countDown();
                    }
                });
                bothSubmitted.countDown();
                return f;
            }, false);

            ExecutionControl parent = ExecutionControl.unbounded();
            try (ExecutionControl child = ExecutionControl.childUnbounded(parent)) {
                AtomicReference<Throwable> thrown = new AtomicReference<>();
                CountDownLatch done = new CountDownLatch(1);
                Thread caller = new Thread(() -> {
                    try {
                        gateway.resolveAll("hang.example", Duration.ofSeconds(3), child);
                    } catch (Throwable t) {
                        thrown.set(t);
                    } finally {
                        done.countDown();
                    }
                });
                caller.start();

                assertThat(bothSubmitted.await(2, TimeUnit.SECONDS)).isTrue();
                parent.cancel(reason);

                assertThat(bothCancelled.await(2, TimeUnit.SECONDS)).isTrue();
                assertThat(done.await(2, TimeUnit.SECONDS)).isTrue();
                assertThat(thrown.get())
                        .isInstanceOf(DnsResolutionException.class)
                        .satisfies(ex -> {
                            DnsResolutionException dre = (DnsResolutionException) ex;
                            assertThat(dre.getFailureReason()).isEqualTo(FailureReason.CANCELLED);
                            assertThat(dre.getCancellationReason()).isEqualTo(reason);
                        });
            }
        }

        // Deadline expiry while waiting terminates wait promptly with CANCELLED / DEADLINE_EXCEEDED
        CountDownLatch expiredCancelled = new CountDownLatch(2);
        DnsJavaResolverGateway slowGateway = new DnsJavaResolverGateway(executor, (q, t, ex) -> {
            CompletableFuture<Message> f = new CompletableFuture<>();
            f.whenComplete((msg, err) -> {
                if (f.isCancelled()) {
                    expiredCancelled.countDown();
                }
            });
            return f;
        }, false);
        ExecutionControl shortDeadline = ExecutionControl.withTimeout(Duration.ofMillis(80));
        assertThatThrownBy(() -> slowGateway.resolveAll("slow.example", Duration.ofSeconds(3), shortDeadline))
                .isInstanceOf(DnsResolutionException.class)
                .satisfies(ex -> {
                    DnsResolutionException dre = (DnsResolutionException) ex;
                    assertThat(dre.getFailureReason()).isEqualTo(FailureReason.CANCELLED);
                    assertThat(dre.getCancellationReason()).isEqualTo(CancellationReason.DEADLINE_EXCEEDED);
                });
        assertThat(expiredCancelled.await(2, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void handlesCancellationRacingWithSubmissionAndFuturePublication() throws Exception {
        for (int racePoint = 0; racePoint < 4; racePoint++) {
            final int point = racePoint;
            CountDownLatch reached = new CountDownLatch(1);
            CountDownLatch cancelled = new CountDownLatch(1);
            AtomicInteger createdHandles = new AtomicInteger();
            AtomicInteger cancelledHandles = new AtomicInteger();

            DnsJavaResolverGateway.LifecycleProbe probe = new DnsJavaResolverGateway.LifecycleProbe() {
                private void pauseIf(boolean match) {
                    if (match) {
                        reached.countDown();
                        try {
                            assertThat(cancelled.await(2, TimeUnit.SECONDS)).isTrue();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }

                @Override
                public void beforeTaskSubmit(boolean isA) {
                    pauseIf(point == 0 && isA);
                }

                @Override
                public void afterTaskPublishBeforeExecute(boolean isA) {
                    pauseIf(point == 1 && !isA);
                }

                @Override
                public void beforeTaskStartGate(boolean isA) {
                    pauseIf(point == 2 && isA);
                }

                @Override
                public void beforeHandlePublish(boolean isA) {
                    pauseIf(point == 3 && !isA);
                }
            };

            DnsJavaResolverGateway gateway = new DnsJavaResolverGateway(executor, (q, t, ex) -> {
                createdHandles.incrementAndGet();
                CompletableFuture<Message> f = new CompletableFuture<>();
                f.whenComplete((msg, err) -> {
                    if (f.isCancelled()) {
                        cancelledHandles.incrementAndGet();
                    }
                });
                return f;
            }, false, probe);

            ExecutionControl control = ExecutionControl.unbounded();
            CountDownLatch cancellationStatePublished = new CountDownLatch(1);
            try (AutoCloseable testListenerReg = control.onCancel(cancellationStatePublished::countDown)) {
                AtomicReference<Throwable> thrown = new AtomicReference<>();
                CountDownLatch done = new CountDownLatch(1);
                Thread caller = new Thread(() -> {
                    try {
                        gateway.resolveAll("race.example", Duration.ofSeconds(3), control);
                    } catch (Throwable t) {
                        thrown.set(t);
                    } finally {
                        done.countDown();
                    }
                });
                caller.start();

                assertThat(reached.await(2, TimeUnit.SECONDS)).isTrue();
                if (point == 1 || point == 3) {
                    // These probes run while gateLock is held; trigger cancel asynchronously and await
                    // the test listener latch (which runs after cancellationState publication and before
                    // the DNS lifecycle listener blocks on gateLock) before releasing the probe.
                    CompletableFuture.runAsync(() -> control.cancel(CancellationReason.EXPLICIT_CANCELLATION));
                    assertThat(cancellationStatePublished.await(2, TimeUnit.SECONDS)).isTrue();
                    cancelled.countDown();
                } else {
                    control.cancel(CancellationReason.EXPLICIT_CANCELLATION);
                    cancelled.countDown();
                }
                assertThat(done.await(2, TimeUnit.SECONDS)).isTrue();

                assertThat(thrown.get())
                        .as("Race point %d must fail with CANCELLED", point)
                        .isInstanceOf(DnsResolutionException.class)
                        .satisfies(ex -> assertThat(((DnsResolutionException) ex).getFailureReason())
                                .isEqualTo(FailureReason.CANCELLED));

                // Every created underlying handle must be cancelled (none leaked)
                assertThat(cancelledHandles.get()).isEqualTo(createdHandles.get());
            }
        }
    }

    @Test
    void singleFamilyFailureCancelsSiblingWithoutCancellingExecutionControlAndPreservesOriginalCause()
            throws Exception {
        for (int failedType : List.of(Type.A, Type.AAAA)) {
            CountDownLatch siblingCreated = new CountDownLatch(1);
            CountDownLatch siblingCancelled = new CountDownLatch(1);
            IllegalStateException rootCause = new IllegalStateException("udp-socket-boom");

            DnsJavaResolverGateway gateway = new DnsJavaResolverGateway(executor, (q, t, ex) -> {
                if (q.getQuestion().getType() == failedType) {
                    CompletableFuture<Message> failed = new CompletableFuture<>();
                    CompletableFuture.runAsync(() -> {
                        try {
                            assertThat(siblingCreated.await(2, TimeUnit.SECONDS)).isTrue();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        failed.completeExceptionally(rootCause);
                    });
                    return failed;
                }
                CompletableFuture<Message> stalledSibling = new CompletableFuture<>();
                stalledSibling.whenComplete((msg, err) -> {
                    if (stalledSibling.isCancelled()) {
                        siblingCancelled.countDown();
                    }
                });
                siblingCreated.countDown();
                return stalledSibling;
            }, false);

            ExecutionControl control = ExecutionControl.unbounded();
            assertThatThrownBy(() -> gateway.resolveAll("fail-fast.example", Duration.ofSeconds(3), control))
                    .isInstanceOf(DnsResolutionException.class)
                    .satisfies(ex -> {
                        DnsResolutionException dre = (DnsResolutionException) ex;
                        assertThat(dre.getFailureReason()).isEqualTo(FailureReason.TEMPORARY_FAILURE);
                        assertThat(dre).hasRootCause(rootCause);
                    });

            assertThat(siblingCancelled.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(control.isCancelled()).isFalse();
        }
    }

    @Test
    void resolvesBothAAndAaaaSuccessfullyAndPropagatesInterruptionWithFlagRestored() throws Exception {
        InetAddress ipv4 = InetAddress.getByName("93.184.216.34");
        InetAddress ipv6 = InetAddress.getByName("2606:2800:220:1:248:1893:25c8:1946");

        DnsJavaResolverGateway successGateway = new DnsJavaResolverGateway(executor, (q, t, ex) -> {
            Message resp = newResponse(q, Rcode.NOERROR);
            if (q.getQuestion().getType() == Type.A) {
                resp.addRecord(new ARecord(q.getQuestion().getName(), DClass.IN, 60, ipv4), Section.ANSWER);
            } else if (q.getQuestion().getType() == Type.AAAA) {
                resp.addRecord(new AAAARecord(q.getQuestion().getName(), DClass.IN, 60, ipv6), Section.ANSWER);
            }
            return CompletableFuture.completedFuture(resp);
        }, false);

        ExecutionControl active = ExecutionControl.withTimeout(Duration.ofSeconds(5));
        List<InetAddress> resolved = successGateway.resolveAll("dual.example", Duration.ofSeconds(1), active);
        assertThat(resolved).containsExactlyInAnyOrder(ipv4, ipv6);
        assertThat(active.isCancelled()).isFalse();

        // Interruption during DNS wait restores interrupt flag and throws InterruptedException
        CountDownLatch submitted = new CountDownLatch(2);
        CountDownLatch handlesCancelled = new CountDownLatch(2);
        DnsJavaResolverGateway hangGateway = new DnsJavaResolverGateway(executor, (q, t, ex) -> {
            CompletableFuture<Message> f = new CompletableFuture<>();
            f.whenComplete((msg, err) -> {
                if (f.isCancelled()) {
                    handlesCancelled.countDown();
                }
            });
            submitted.countDown();
            return f;
        }, false);

        AtomicBoolean interruptedWithFlag = new AtomicBoolean(false);
        CountDownLatch interruptDone = new CountDownLatch(1);
        Thread caller = new Thread(() -> {
            try {
                hangGateway.resolveAll("interrupt.example", Duration.ofSeconds(3), ExecutionControl.unbounded());
            } catch (InterruptedException ex) {
                interruptedWithFlag.set(Thread.currentThread().isInterrupted());
            } catch (Throwable ignored) {
                // Unexpected
            } finally {
                interruptDone.countDown();
            }
        });
        caller.start();
        assertThat(submitted.await(2, TimeUnit.SECONDS)).isTrue();
        LockSupport.parkNanos(5_000_000L);
        caller.interrupt();

        assertThat(interruptDone.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(interruptedWithFlag.get()).isTrue();
        assertThat(handlesCancelled.await(2, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void immediateFirstQueryFailureBeforeSecondSubmissionPreservesOriginalFailureAndNotCancelled()
            throws Exception {
        IllegalStateException immediateCause = new IllegalStateException("immediate-a-failure");
        CountDownLatch beforeSecondSubmit = new CountDownLatch(1);
        CountDownLatch aFailed = new CountDownLatch(1);

        DnsJavaResolverGateway.LifecycleProbe probe = new DnsJavaResolverGateway.LifecycleProbe() {
            @Override
            public void beforeTaskSubmit(boolean isA) {
                if (!isA) {
                    beforeSecondSubmit.countDown();
                    try {
                        assertThat(aFailed.await(2, TimeUnit.SECONDS)).isTrue();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        };

        DnsJavaResolverGateway gateway = new DnsJavaResolverGateway(executor, (q, t, ex) -> {
            if (q.getQuestion().getType() == Type.A) {
                CompletableFuture<Message> failed = new CompletableFuture<>();
                failed.completeExceptionally(immediateCause);
                aFailed.countDown();
                return failed;
            }
            return new CompletableFuture<>();
        }, false, probe);

        ExecutionControl control = ExecutionControl.unbounded();
        assertThatThrownBy(() -> gateway.resolveAll("immediate-fail.example", Duration.ofSeconds(3), control))
                .isInstanceOf(DnsResolutionException.class)
                .satisfies(ex -> {
                    DnsResolutionException dre = (DnsResolutionException) ex;
                    assertThat(dre.getFailureReason()).isEqualTo(FailureReason.TEMPORARY_FAILURE);
                    assertThat(dre).hasRootCause(immediateCause);
                });
        assertThat(beforeSecondSubmit.getCount()).isZero();
        assertThat(control.isCancelled()).isFalse();
    }

    @Test
    void siblingCompletableFutureCancellationCallbackExecutesOutsideGateLock() throws Exception {
        CountDownLatch siblingCreated = new CountDownLatch(1);
        CountDownLatch callbackEntered = new CountDownLatch(1);
        AtomicBoolean gateLockContended = new AtomicBoolean(false);
        IllegalStateException rootCause = new IllegalStateException("a-failed-first");
        ExecutionControl control = ExecutionControl.unbounded();

        DnsJavaResolverGateway gateway = new DnsJavaResolverGateway(executor, (q, t, ex) -> {
            if (q.getQuestion().getType() == Type.A) {
                CompletableFuture<Message> failed = new CompletableFuture<>();
                CompletableFuture.runAsync(() -> {
                    try {
                        assertThat(siblingCreated.await(2, TimeUnit.SECONDS)).isTrue();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    failed.completeExceptionally(rootCause);
                });
                return failed;
            }
            CompletableFuture<Message> sibling = new CompletableFuture<>();
            sibling.whenComplete((msg, err) -> {
                if (sibling.isCancelled()) {
                    callbackEntered.countDown();
                    // If gateLock were held here, cancelling ExecutionControl (which acquires gateLock
                    // in abortForExecutionCancellation) from another thread would deadlock.
                    CompletableFuture<Void> cancelFromOtherThread = CompletableFuture.runAsync(
                            () -> control.cancel(CancellationReason.EXPLICIT_CANCELLATION));
                    try {
                        cancelFromOtherThread.get(2, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        gateLockContended.set(true);
                    }
                }
            });
            siblingCreated.countDown();
            return sibling;
        }, false);

        assertThatThrownBy(() -> gateway.resolveAll("lock-free.example", Duration.ofSeconds(3), control))
                .isInstanceOf(DnsResolutionException.class);
        assertThat(callbackEntered.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(gateLockContended.get()).isFalse();
    }

    @Test
    void deadlineExpiryDuringTaskSubmissionAndTaskStartRunsListenersOutsideGateLock() throws Exception {
        for (boolean expireAtStartGate : List.of(false, true)) {
            AtomicInteger dnsInvocations = new AtomicInteger();
            ExecutionControl control = ExecutionControl.withTimeout(Duration.ofMillis(30));
            long deadline = control.deadlineNanos().orElseThrow();
            AtomicBoolean listenerSawTimeout = new AtomicBoolean(false);
            CountDownLatch listenerExecuted = new CountDownLatch(1);
            AtomicReference<CompletableFuture<Message>> firstHandleRef = new AtomicReference<>();

            control.onCancel(() -> {
                listenerExecuted.countDown();
                // Trigger a CompletableFuture callback on another thread that acquires gateLock (onHandleFailed).
                // If gateLock were held by this thread during listener execution, waiting on it would deadlock.
                CompletableFuture<Message> firstHandle = firstHandleRef.get();
                if (firstHandle != null) {
                    CompletableFuture<Void> async = CompletableFuture.runAsync(
                            () -> firstHandle.completeExceptionally(new IllegalStateException("from-listener")));
                    try {
                        async.get(2, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } catch (Exception e) {
                        listenerSawTimeout.set(true);
                    }
                }
            });

            DnsJavaResolverGateway.LifecycleProbe probe = new DnsJavaResolverGateway.LifecycleProbe() {
                private void waitUntilExpired() {
                    long rem;
                    while ((rem = deadline - System.nanoTime()) > 0L) {
                        LockSupport.parkNanos(Math.min(rem, 2_000_000L));
                    }
                }

                @Override
                public void beforeTaskSubmit(boolean isA) {
                    if (!expireAtStartGate && !isA) {
                        waitUntilExpired();
                    }
                }

                @Override
                public void beforeTaskStartGate(boolean isA) {
                    if (expireAtStartGate && !isA) {
                        waitUntilExpired();
                    }
                }
            };

            DnsJavaResolverGateway gateway = new DnsJavaResolverGateway(executor, (q, t, ex) -> {
                dnsInvocations.incrementAndGet();
                CompletableFuture<Message> f = new CompletableFuture<>();
                firstHandleRef.compareAndSet(null, f);
                return f;
            }, false, probe);

            assertThatThrownBy(() -> gateway.resolveAll("expire-mid-submit.example", Duration.ofSeconds(3), control))
                    .isInstanceOf(DnsResolutionException.class)
                    .satisfies(ex -> {
                        DnsResolutionException dre = (DnsResolutionException) ex;
                        assertThat(dre.getFailureReason()).isEqualTo(FailureReason.CANCELLED);
                        assertThat(dre.getCancellationReason()).isEqualTo(CancellationReason.DEADLINE_EXCEEDED);
                    });

            assertThat(listenerExecuted.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(listenerSawTimeout.get()).isFalse();
            // AAAA was never sent because deadline expired before AAAA submission/start
            assertThat(dnsInvocations.get()).isLessThanOrEqualTo(1);
        }
    }
}
