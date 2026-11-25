package org.sitenetsoft.quarkus.irods.client.internal;

import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import io.smallrye.mutiny.Uni;

/**
 * Hands a resource (something that must be closed, such as an open replica holding a pooled
 * connection) to a subscriber so that it is never lost: either the subscriber gets it, or it is
 * discarded (closed).
 * <p>
 * The problem: when a Uni's item and a cancellation race, Mutiny decides the winner inside its
 * emitter with its own compare-and-set, and a losing item is silently dropped. A flag of our own
 * cannot see which side won that compare-and-set. So we watch the outcome instead: a marker
 * stage right after the emitter records that the item really went downstream (Mutiny skips it
 * if the subscription was cancelled). {@code complete} runs that stage synchronously, so when
 * {@code complete} returns we know: marker set, the subscriber has it; not set, we still own it
 * and discard it.
 * <p>
 * For the same reason the move to the caller's context (ruling R8) happens here, before
 * {@code complete}, and not as a later {@code emitOn}: an {@code emitOn} queued behind a busy
 * event loop is one more place where a cancellation could drop the item.
 * <p>
 * {@code work} is subscribed by this class and never cancelled, so it always runs to its end
 * (the open is not abandoned half-way).
 */
public final class HandOff {

    private HandOff() {
    }

    /**
     * @param work produces the resource; subscribed once per subscription of the result, never cancelled
     * @param deliverOn where to emit the item or failure, or null for the thread that completes {@code work}
     * @param discard closes a resource the subscriber did not take
     */
    public static <T> Uni<T> handOff(Uni<T> work, Executor deliverOn, Consumer<T> discard) {
        return Uni.createFrom().deferred(() -> {
            AtomicBoolean taken = new AtomicBoolean();
            return Uni.createFrom().<T>emitter(emitter -> work.subscribe().with(
                    item -> run(deliverOn, () -> {
                        emitter.complete(item); // ignored if the subscriber is gone
                        if (!taken.get()) {
                            discard.accept(item);
                        }
                    }),
                    failure -> run(deliverOn, () -> emitter.fail(failure))))
                    // The marker: only reached if the item really goes downstream.
                    .onItem().invoke(item -> taken.set(true));
        });
    }

    private static void run(Executor executor, Runnable task) {
        if (executor == null) {
            task.run();
        } else {
            executor.execute(task);
        }
    }
}
