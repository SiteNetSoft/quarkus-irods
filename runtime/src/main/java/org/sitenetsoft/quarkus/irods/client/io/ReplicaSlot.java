package org.sitenetsoft.quarkus.irods.client.io;

import io.smallrye.mutiny.Uni;

/**
 * The single owner of the replica a reader or writer opens. Created (without any I/O) when the
 * read or write is subscribed; the open replica is stored here the moment it arrives, before any
 * Mutiny operator could drop it. Whatever happens afterwards (an operator cancelled before it
 * saw the stream, a failure, a cancellation), {@link #abort()} finds the stream here and gives it
 * up, or, if the open is still running, makes the arriving stream give itself up.
 * <p>
 * Giving up depends on what the replica was opened for: a read is closed without updating
 * anything; a write is {@link IrodsDataObjectStream#abandon abandoned} (connection dropped, no
 * close), because a close without update_status would leave the replica locked (ruling R10).
 */
final class ReplicaSlot {

    private final Uni<IrodsDataObjectStream> opening;
    private final boolean writing;
    // Guarded by "this". Plain locking: two fields, touched a few times per read or write.
    private IrodsDataObjectStream stream;
    private boolean aborted;

    /** @param writing the replica is opened for writing (abort abandons it instead of closing it) */
    ReplicaSlot(Uni<IrodsDataObjectStream> opening, boolean writing) {
        this.opening = opening;
        this.writing = writing;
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
                giveUp(opened).subscribe().with(ignored -> {
                }, ignored -> {
                });
            }
        }, emitter::fail));
    }

    /**
     * Gives the replica up (a read: closed without updating size or status; a write: abandoned),
     * unless it is already closed (or being closed by its owner). Completes when a read's close is
     * answered, at once for a write. If the open is still running, the stream is given up as soon
     * as it arrives and this completes at once.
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
        return giveUp(current);
    }

    /** {@link #abort()} where nobody waits for the outcome (cancellation). */
    void abortQuietly() {
        abort().subscribe().with(ignored -> {
        }, ignored -> {
        });
    }

    private Uni<Void> giveUp(IrodsDataObjectStream stream) {
        if (writing) {
            stream.abandon();
            return Uni.createFrom().voidItem();
        }
        return stream.close(false, false, false);
    }
}
