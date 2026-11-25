package org.sitenetsoft.quarkus.irods.client.io;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.buffer.Buffer;

/**
 * Reads a data object as a {@code Multi<Buffer>} of chunks.
 * <p>
 * <b>Backpressure.</b> Each chunk is one rcDataObjRead, sent only when the downstream has asked
 * for an item, and only after the previous read answered: at most one read is in flight and
 * nothing is read ahead. This comes from {@code Multi.createBy().repeating().uni(...)}: it
 * subscribes to the next read only once the previous one has produced its item and the
 * downstream still has unmet demand.
 * <p>
 * <b>Lifetime.</b> {@code Multi.createFrom().resourceFromUni} opens the stream on subscription and
 * runs the finalizer, a close without updating anything, exactly once: on completion, on failure
 * (the read's error is reported first; a failing close is added to it) and on cancellation. The
 * stream releases the connection once the close is answered.
 * <p>
 * <b>Cancellation during a read.</b> The close goes to the same connection, which sends requests
 * strictly in order and only after the previous reply arrived. So the close waits for the
 * in-flight read's reply (which is then discarded), and only then is sent.
 */
public final class DataObjectReader {

    private DataObjectReader() {
    }

    /**
     * @param opening opens the replica for reading (on subscription)
     * @param offset where to start, 0 or more
     * @param length how many bytes to deliver at most, or -1 for up to the end
     * @param chunkSize bytes asked for per read request
     */
    public static Multi<Buffer> read(Uni<IrodsDataObjectStream> opening, long offset, long length, int chunkSize) {
        return Multi.createFrom()
                .resourceFromUni(() -> opening, stream -> chunks(stream, offset, length, chunkSize))
                .withFinalizer(
                        DataObjectReader::closeQuietly, // completed
                        (stream, failure) -> closeQuietly(stream), // failed
                        DataObjectReader::closeQuietly); // cancelled
    }

    /** A read changes nothing, so the close updates nothing. */
    private static Uni<Void> closeQuietly(IrodsDataObjectStream stream) {
        return stream.close(false, false, false);
    }

    private static Multi<Buffer> chunks(IrodsDataObjectStream stream, long offset, long length, int chunkSize) {
        return Multi.createBy().repeating()
                .uni(() -> new Position(offset, length), position -> position.next(stream, chunkSize))
                // An empty Buffer means the end (of the object or of the range); it is not emitted.
                .until(chunk -> chunk.length() == 0);
    }

    /** Where the read stands. Used by one read at a time, so it needs no locking. */
    private static final class Position {
        private final long offset;
        /** Bytes still to deliver, or -1 for "up to the end". */
        private long remaining;
        private boolean started;

        Position(long offset, long length) {
            this.offset = offset;
            this.remaining = length;
        }

        Uni<Buffer> next(IrodsDataObjectStream stream, int chunkSize) {
            if (remaining == 0) {
                return Uni.createFrom().item(Buffer.buffer()); // the range is complete
            }
            // Never ask for more than the range still needs, so the last chunk comes back trimmed.
            int len = remaining < 0 ? chunkSize : (int) Math.min(chunkSize, remaining);
            Uni<Buffer> read;
            if (!started && offset > 0) {
                // A ranged read first moves to the start of the range.
                read = stream.seek(offset, IrodsDataObjectStream.SEEK_SET).flatMap(position -> stream.read(len));
            } else {
                read = stream.read(len);
            }
            started = true;
            return read.invoke(chunk -> {
                if (remaining > 0) {
                    remaining -= chunk.length();
                }
            });
        }
    }
}
