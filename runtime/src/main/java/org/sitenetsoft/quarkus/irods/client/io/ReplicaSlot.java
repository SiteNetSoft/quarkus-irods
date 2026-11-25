package org.sitenetsoft.quarkus.irods.client.io;

import io.smallrye.mutiny.Uni;

/**
 * The single owner of the replica a reader or writer opens. Created (without any I/O) when the
 * read or write is subscribed; the open replica is stored here the moment it arrives, before any
 * Mutiny operator could drop it. Whatever happens afterwards (an operator cancelled before it
 * saw the stream, a failure, a cancellation), {@link #abort()} finds the stream here and closes
 * it, or, if the open is still running, makes the arriving stream close itself.
 */
final class ReplicaSlot {

    private final Uni<IrodsDataObjectStream> opening;
    // Guarded by "this". Plain locking: two fields, touched a few times per read or write.
    private IrodsDataObjectStream stream;
    private boolean aborted;

    ReplicaSlot(Uni<IrodsDataObjectStream> opening) {
        this.opening = opening;
    }

    /**
     * Opens the replica (once). The open itself is never cancelled: if this Uni's subscriber goes
     * away, the stream still lands in the slot and {@link #abort()} closes it.
     */
    Uni<IrodsDataObjectStream> stream() {
        return Uni.createFrom().emitter(emitter -> opening.subscribe().with(opened -> {
            boolean keep;
            synchronized (this) {
                keep = !aborted;
                if (keep) {
                    stream = opened;
                }
            }
            if (keep) {
                emitter.complete(opened); // even if dropped, the slot still holds it
            } else {
                closeQuietly(opened);
            }
        }, emitter::fail));
    }

    /**
     * Closes the replica without updating size or status, unless it is already closed (or being
     * closed by its owner). Completes when that close is answered. If the open is still running,
     * the stream is closed as soon as it arrives and this completes at once.
     */
    Uni<Void> abort() {
        IrodsDataObjectStream current;
        synchronized (this) {
            aborted = true;
            current = stream;
        }
        if (current == null || current.isClosed()) {
            return Uni.createFrom().voidItem();
        }
        return current.close(false, false, false);
    }

    /** {@link #abort()} where nobody waits for the outcome (cancellation). */
    void abortQuietly() {
        abort().subscribe().with(ignored -> {
        }, ignored -> {
        });
    }

    private static void closeQuietly(IrodsDataObjectStream stream) {
        stream.close(false, false, false).subscribe().with(ignored -> {
        }, ignored -> {
        });
    }
}
