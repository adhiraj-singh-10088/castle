package com.castle.broker;

import com.castle.protocol.ResponseBody;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * A response that is not ready when the request is handled: a completion condition,
 * a deadline, and the future the connection thread waits on.
 *
 * <p>Two castle paths use it. Produce with acks=all waits for durability — the batch
 * is appended, but the acknowledgement may only be sent once
 * {@link com.castle.storage.PartitionLog#durableOffset()} reaches the batch's last
 * offset + 1. Fetch waits for data — the request carries {@code min_bytes} and
 * {@code max_wait_ms}, and the answer is built as soon as that much data is
 * available (or the deadline arrives and the handler answers with what it has).
 * Once replication arrives the produce condition becomes the high watermark; this
 * class does not change.
 *
 * <p>Waiting is always bounded. {@link #await()} waits at most until the deadline and
 * completes with the timeout body when the condition has not held by then. Never an
 * unbounded wait.
 */
public final class DelayedResponse {

    private final long deadlineNanos;
    private final BooleanSupplier condition;
    private final Supplier<ResponseBody> onConditionMet;
    private final Supplier<ResponseBody> onTimeout;
    private final CompletableFuture<ResponseBody> body = new CompletableFuture<>();

    public DelayedResponse(long timeoutMs, BooleanSupplier condition,
            Supplier<ResponseBody> onConditionMet, Supplier<ResponseBody> onTimeout) {
        this.deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(0, timeoutMs));
        this.condition = condition;
        this.onConditionMet = onConditionMet;
        this.onTimeout = onTimeout;
    }

    /** The deadline on the {@link System#nanoTime()} clock. */
    public long deadlineNanos() {
        return deadlineNanos;
    }

    public boolean isDone() {
        return body.isDone();
    }

    /**
     * Re-tries the completion condition. When it holds, the response body is built and
     * the waiter released. Returns true once the response is in the future — either
     * just now or earlier — which is how the watch list knows to drop the operation.
     * Completing twice is harmless: the future keeps the first result.
     */
    public boolean tryComplete() {
        if (body.isDone()) {
            return true;
        }
        if (!condition.getAsBoolean()) {
            return false;
        }
        body.complete(onConditionMet.get());
        return true;
    }

    /** The deadline passed: release the waiter with the timeout body (idempotent). */
    public void expire() {
        if (!body.isDone()) {
            body.complete(onTimeout.get());
        }
    }

    /**
     * Registers a callback that runs exactly once when the response body completes —
     * the condition met, the deadline expired, or either. {@code watch} uses it to
     * remove the operation from the watch list, so an expired wait never stays
     * registered waiting for an append that may never come. If the body is already
     * complete the callback runs immediately on this thread.
     */
    public void whenDone(Runnable action) {
        body.whenComplete((completedBody, failure) -> action.run());
    }

    /**
     * Waits for the body with the deadline as an explicit bound. If the wait itself
     * reaches the deadline (the last few milliseconds can race any timer), the caller
     * expires the operation on the spot — the bound never depends on another thread
     * having noticed first.
     */
    public ResponseBody await() {
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining > 0 && !body.isDone()) {
            try {
                return body.get(remaining, TimeUnit.NANOSECONDS);
            } catch (TimeoutException deadlineReached) {
                // fall through: expire() and return the timeout body
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException cannotHappen) {
                throw new IllegalStateException("delayed response completed exceptionally", cannotHappen);
            }
        }
        expire();
        return body.join();
    }
}
