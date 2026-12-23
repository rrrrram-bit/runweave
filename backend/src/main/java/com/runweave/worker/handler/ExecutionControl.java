package com.runweave.worker.handler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Thread-safe cooperative cancellation and monotonic deadline coordinator for handler execution.
 *
 * <p>Each {@link #unbounded()} call returns a fresh independent instance so mutable listener
 * state is never shared across jobs.
 */
public final class ExecutionControl implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ExecutionControl.class);

    private final Long deadlineNanos;
    private final boolean parentDeadlineOwned;
    private final AtomicReference<ExecutionControl> deadlineOwnerRef = new AtomicReference<>();
    private final AtomicReference<CancellationReason> cancellationState = new AtomicReference<>(null);
    private volatile CancellationInfo cancellationInfo;
    private final List<ListenerRegistration> listeners = new ArrayList<>();
    private final Object lock = new Object();
    private final AtomicReference<AutoCloseable> parentRegistration = new AtomicReference<>();
    private final AtomicReference<ExecutionControl> parentRef = new AtomicReference<>();

    private ExecutionControl(Long deadlineNanos, ExecutionControl deadlineOwner) {
        this.deadlineNanos = deadlineNanos;
        this.parentDeadlineOwned = deadlineOwner != null;
        this.deadlineOwnerRef.set(deadlineOwner);
    }

    public static ExecutionControl unbounded() {
        return new ExecutionControl(null, null);
    }

    public static ExecutionControl withDeadlineNanos(long deadlineNanos) {
        return new ExecutionControl(deadlineNanos, null);
    }

    private static final Duration MAX_TIMEOUT = Duration.ofNanos(Long.MAX_VALUE);

    public static ExecutionControl withTimeout(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout must not be null");
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        long timeoutNanos = timeout.compareTo(MAX_TIMEOUT) >= 0 ? Long.MAX_VALUE : timeout.toNanos();
        return new ExecutionControl(System.nanoTime() + timeoutNanos, null);
    }

    public static ExecutionControl childUnbounded(ExecutionControl parent) {
        Objects.requireNonNull(parent, "parent must not be null");
        OptionalLong parentDeadline = parent.deadlineNanos();
        ExecutionControl child = parentDeadline.isPresent()
                ? new ExecutionControl(parentDeadline.getAsLong(), parent)
                : new ExecutionControl(null, null);
        return linkParent(parent, child, LinkProbe.NOOP);
    }

    public static ExecutionControl childWithTimeout(ExecutionControl parent, Duration childTimeout) {
        Objects.requireNonNull(parent, "parent must not be null");
        Objects.requireNonNull(childTimeout, "childTimeout must not be null");
        if (childTimeout.isZero() || childTimeout.isNegative()) {
            throw new IllegalArgumentException("childTimeout must be positive");
        }
        long timeoutNanos = childTimeout.compareTo(MAX_TIMEOUT) >= 0 ? Long.MAX_VALUE : childTimeout.toNanos();
        return childWithDeadlineNanos(parent, System.nanoTime() + timeoutNanos);
    }

    public static ExecutionControl childWithDeadlineNanos(ExecutionControl parent, long childDeadlineNanos) {
        return childWithDeadlineNanos(parent, childDeadlineNanos, LinkProbe.NOOP);
    }

    static ExecutionControl childWithDeadlineNanos(
            ExecutionControl parent,
            long childDeadlineNanos,
            LinkProbe linkProbe) {
        Objects.requireNonNull(parent, "parent must not be null");
        Objects.requireNonNull(linkProbe, "linkProbe must not be null");
        OptionalLong parentDeadlineOpt = parent.deadlineNanos();
        boolean parentOwnsDeadline = parentDeadlineOpt.isPresent()
                && (parentDeadlineOpt.getAsLong() - childDeadlineNanos) <= 0L;
        ExecutionControl child = parentOwnsDeadline
                ? new ExecutionControl(parentDeadlineOpt.getAsLong(), parent)
                : new ExecutionControl(childDeadlineNanos, null);
        return linkParent(parent, child, linkProbe);
    }

    @FunctionalInterface
    interface LinkProbe {
        LinkProbe NOOP = () -> {};

        void beforeAcquireParentLock();
    }

    private static ExecutionControl linkParent(
            ExecutionControl parent,
            ExecutionControl child,
            LinkProbe linkProbe) {
        linkProbe.beforeAcquireParentLock();
        CancellationReason immediateParentReason = null;
        boolean claimedLocalDeadline = false;

        synchronized (parent.lock) {
            CancellationReason parentState = parent.cancellationState.get();
            if (parentState != null) {
                immediateParentReason = parentState;
            } else if (!child.isParentDeadlineOwned()
                    && child.deadlineNanos != null
                    && (child.deadlineNanos - System.nanoTime()) <= 0L) {
                child.recordLocalDeadlineBeforePublication();
                claimedLocalDeadline = true;
            } else {
                ListenerRegistration registration = new ListenerRegistration(() -> {
                    CancellationReason reason = parent.cancellationReason()
                            .orElse(CancellationReason.PARENT_CANCELLED);
                    child.cancelFromParent(reason);
                });
                parent.listeners.add(registration);
                child.parentRef.set(parent);
                child.parentRegistration.set(parent.createDeregistrationHandle(registration));
            }
        }

        if (immediateParentReason != null) {
            child.cancelFromParent(immediateParentReason);
            return child;
        }
        if (claimedLocalDeadline) {
            return child;
        }
        parent.isExpired();
        return child;
    }

    private void recordLocalDeadlineBeforePublication() {
        synchronized (lock) {
            if (cancellationState.get() != null) {
                return;
            }
            this.cancellationInfo = new CancellationInfo(CancellationReason.DEADLINE_EXCEEDED, CancellationSource.LOCAL);
            cancellationState.compareAndSet(null, CancellationReason.DEADLINE_EXCEEDED);
        }
    }

    private AutoCloseable createDeregistrationHandle(ListenerRegistration registration) {
        return () -> {
            synchronized (lock) {
                listeners.remove(registration);
            }
        };
    }

    public boolean isParentDeadlineOwned() {
        return parentDeadlineOwned;
    }

    public OptionalLong deadlineNanos() {
        return deadlineNanos == null ? OptionalLong.empty() : OptionalLong.of(deadlineNanos);
    }

    public boolean isCancelled() {
        return cancellationState.get() != null;
    }

    public Optional<CancellationReason> cancellationReason() {
        return Optional.ofNullable(cancellationState.get());
    }

    public Optional<CancellationInfo> cancellationSnapshot() {
        CancellationReason state = cancellationState.get();
        if (state == null) {
            return Optional.empty();
        }
        CancellationInfo info = this.cancellationInfo;
        if (info == null || info.reason() != state) {
            throw new IllegalStateException("Inconsistent ExecutionControl cancellation snapshot");
        }
        return Optional.of(info);
    }

    public boolean deadlineExceeded() {
        isExpired();
        return cancellationState.get() == CancellationReason.DEADLINE_EXCEEDED;
    }

    public boolean isExpired() {
        return triggerDeadlineIfExpired();
    }

    /**
     * Checks whether the monotonic deadline has elapsed and, if so, atomically transitions
     * this control (or its deadline owner) to {@link CancellationReason#DEADLINE_EXCEEDED}
     * and invokes registered cancellation listeners once unless already cancelled.
     */
    public boolean triggerDeadlineIfExpired() {
        if (deadlineNanos == null) {
            return false;
        }
        if ((deadlineNanos - System.nanoTime()) <= 0L) {
            handleDeadlineExpiry();
            return true;
        }
        return false;
    }

    /**
     * Returns remaining nanoseconds until the monotonic deadline, or empty if unbounded.
     * Triggers {@link #cancel(CancellationReason)} with {@link CancellationReason#DEADLINE_EXCEEDED}
     * on the deadline owner if the deadline has already expired.
     */
    public OptionalLong remainingNanos() {
        if (deadlineNanos == null) {
            return OptionalLong.empty();
        }
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0L) {
            handleDeadlineExpiry();
            return OptionalLong.of(0L);
        }
        return OptionalLong.of(remaining);
    }

    private void handleDeadlineExpiry() {
        if (parentDeadlineOwned) {
            ExecutionControl owner = deadlineOwnerRef.get();
            if (owner != null) {
                owner.isExpired();
            } else {
                cancelFromParent(CancellationReason.DEADLINE_EXCEEDED);
            }
        } else {
            expireLocalDeadline();
        }
    }

    private void expireLocalDeadline() {
        ExecutionControl parent = parentRef.get();
        if (parent == null) {
            cancel(CancellationReason.DEADLINE_EXCEEDED);
            return;
        }
        List<ListenerRegistration> toInvoke;
        synchronized (parent.lock) {
            CancellationReason parentReason = parent.cancellationState.get();
            if (parentReason != null) {
                toInvoke = tryTransitionLocked(parentReason, CancellationSource.PARENT);
            } else {
                toInvoke = tryTransitionLocked(CancellationReason.DEADLINE_EXCEEDED, CancellationSource.LOCAL);
            }
        }
        if (toInvoke != null) {
            finishCancellation(toInvoke);
        }
    }

    public void cancel() {
        cancel(CancellationReason.EXPLICIT_CANCELLATION);
    }

    public void cancel(CancellationReason reason) {
        cancelWithSource(reason, CancellationSource.LOCAL);
    }

    public void cancelFromParent(CancellationReason reason) {
        cancelWithSource(reason, CancellationSource.PARENT);
    }

    private void cancelWithSource(CancellationReason reason, CancellationSource source) {
        List<ListenerRegistration> toInvoke = tryTransitionLocked(reason, source);
        if (toInvoke != null) {
            finishCancellation(toInvoke);
        }
    }

    private List<ListenerRegistration> tryTransitionLocked(CancellationReason reason, CancellationSource source) {
        Objects.requireNonNull(reason, "reason must not be null");
        Objects.requireNonNull(source, "source must not be null");
        synchronized (lock) {
            if (cancellationState.get() != null) {
                return null;
            }
            this.cancellationInfo = new CancellationInfo(reason, source);
            if (!cancellationState.compareAndSet(null, reason)) {
                return null;
            }
            List<ListenerRegistration> toInvoke = listeners.isEmpty() ? List.of() : List.copyOf(listeners);
            listeners.clear();
            return toInvoke;
        }
    }

    private void finishCancellation(List<ListenerRegistration> toInvoke) {
        close();
        for (ListenerRegistration registration : toInvoke) {
            invokeQuietly(registration.listener);
        }
    }

    int listenerCount() {
        synchronized (lock) {
            return listeners.size();
        }
    }

    boolean hasParentRegistration() {
        return parentRegistration.get() != null;
    }

    boolean hasDeadlineOwnerReference() {
        return deadlineOwnerRef.get() != null;
    }

    boolean hasParentReference() {
        return parentRef.get() != null;
    }

    @Override
    public void close() {
        deadlineOwnerRef.set(null);
        parentRef.set(null);
        AutoCloseable reg = parentRegistration.getAndSet(null);
        if (reg != null) {
            try {
                reg.close();
            } catch (Exception ignored) {
                // Best-effort parent listener cleanup
            }
        }
    }

    public AutoCloseable onCancel(Runnable listener) {
        Objects.requireNonNull(listener, "listener must not be null");
        ListenerRegistration registration = new ListenerRegistration(listener);
        boolean invokeImmediately;
        synchronized (lock) {
            if (cancellationState.get() != null) {
                invokeImmediately = true;
            } else {
                listeners.add(registration);
                invokeImmediately = false;
            }
        }
        if (invokeImmediately) {
            invokeQuietly(listener);
            return () -> {};
        }
        return () -> {
            synchronized (lock) {
                listeners.remove(registration);
            }
        };
    }

    private static final class ListenerRegistration {
        private final Runnable listener;

        ListenerRegistration(Runnable listener) {
            this.listener = listener;
        }
    }

    private static void invokeQuietly(Runnable listener) {
        try {
            listener.run();
        } catch (RuntimeException ex) {
            log.warn("ExecutionControl cancellation listener failed: {}", ex.getClass().getSimpleName());
        }
    }
}
