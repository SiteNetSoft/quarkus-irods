package org.sitenetsoft.quarkus.irods.client.io;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import org.irods.irods4j.low_level.protocol.packing_instructions.DataObjInp_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.RodsObjStat_PI;
import org.sitenetsoft.quarkus.irods.client.connection.ApiNumbers;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;
import org.sitenetsoft.quarkus.irods.client.internal.Kvp;
import org.sitenetsoft.quarkus.irods.client.model.WriteResult;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.buffer.Buffer;

/**
 * Writes a {@code Multi<Buffer>} to an open replica, one rcDataObjWrite per chunk of
 * {@code chunkSize} bytes (the last chunk may be shorter).
 * <p>
 * <b>Backpressure.</b> Two stages, both {@code concatenate} without prefetch, which ask their
 * upstream for one item only when their downstream wants one:
 * <ol>
 * <li>a coalescing stage turns each upstream Buffer into the full chunks it completes (none, one
 * or several) and keeps the remainder for the next Buffer; the remainder goes out last;</li>
 * <li>{@code transformToUniAndConcatenate} sends one write per chunk and asks for the next chunk
 * only when that write has been answered.</li>
 * </ol>
 * So there is never more than one write in flight, and the upstream is asked for its next Buffer
 * only when the previous write completed and no full chunk is waiting. At most one chunk plus one
 * upstream Buffer is held in memory. (A plain {@code emitOn} or a prefetching flatMap would ask the
 * upstream for several items ahead of the writes.)
 * <p>
 * <b>Outcomes.</b> All written: close with update_size and update_status (and compute_checksum if
 * asked), then, on the same connection, read the checksum. Upstream or write failure: the
 * replica is {@link IrodsDataObjectStream#abandon abandoned}, not closed: the connection is
 * dropped, and the server agent finalizes the replica as stale and unlocks it, so the object can
 * be overwritten or removed by the same user (ruling R10; a close without update_status would
 * leave it locked). Then the write fails with the original error. A short write (the server took
 * fewer bytes than sent) is a failure too. Cancellation: the same, also while a write is in
 * flight (the dropped connection is never used again, so its late reply harms nothing). The
 * replica is owned by a {@link ReplicaSlot}, so it is given up whenever the cancellation comes,
 * also during the open. An empty upstream still opens (creating or truncating the object) and
 * closes with update_size.
 */
public final class DataObjectWriter {

    private DataObjectWriter() {
    }

    /**
     * @param opening opens the replica for writing (on subscription)
     * @param computeChecksum have the server compute the checksum on close; it is then returned
     */
    public static Uni<WriteResult> write(Uni<IrodsDataObjectStream> opening, String logicalPath, Multi<Buffer> data,
            int chunkSize, boolean computeChecksum) {
        return Uni.createFrom().deferred(() -> {
            // The slot owns the stream from the moment it is open, so a cancellation that comes
            // before flatMap has passed the stream on still finds it and gives it up.
            ReplicaSlot slot = new ReplicaSlot(opening, true);
            return slot.stream()
                    .flatMap(stream -> writeChunks(stream, data, chunkSize)
                            .flatMap(bytesWritten -> stream.closeThen(true, true, computeChecksum,
                                    conn -> computeChecksum ? storedChecksum(conn, logicalPath)
                                            : Uni.createFrom().<String>nullItem())
                                    .map(checksum -> new WriteResult(logicalPath, bytesWritten,
                                            stream.replicaNumber(), checksum))))
                    .onFailure().recoverWithUni(failure -> abort(slot, failure))
                    .onCancellation().invoke(slot::abortQuietly);
        });
    }

    /**
     * Writes every chunk in order at the stream's current position; completes with the total the
     * server reported. Also used by {@link ParallelWriter} for each range.
     */
    static Uni<Long> writeChunks(IrodsDataObjectStream stream, Multi<Buffer> data, int chunkSize) {
        Coalescer coalescer = new Coalescer(chunkSize);
        return data
                .onItem().transformToIterable(coalescer::add)
                .onCompletion().continueWith(coalescer::rest)
                .onItem().transformToUniAndConcatenate(stream::write)
                .collect().with(Collectors.summingLong(Integer::longValue));
    }

    /**
     * After a failure: abandon the replica (drop the connection, see
     * {@link IrodsDataObjectStream#abandon}) and report the original failure. If the replica is
     * already closed (the failing step was the final close itself, which also dropped or released
     * the connection) or never opened, there is nothing to do.
     */
    private static Uni<WriteResult> abort(ReplicaSlot slot, Throwable failure) {
        return slot.abort().onItemOrFailure().transformToUni((ignored, unexpected) -> Uni.createFrom().failure(failure));
    }

    /** The checksum the catalog now holds for the object (rcObjStat). */
    static Uni<String> storedChecksum(IrodsConnection conn, String logicalPath) {
        DataObjInp_PI input = new DataObjInp_PI();
        input.objPath = logicalPath;
        input.KeyValPair_PI = new Kvp().build();
        return conn.request(ApiNumbers.OBJ_STAT, input, Buffer.buffer()).map(reply -> {
            String checksum = reply.body(RodsObjStat_PI.class).chksum;
            return checksum == null || checksum.isEmpty() ? null : checksum;
        });
    }

    /**
     * Cuts a sequence of Buffers of any size into chunks of exactly {@code chunkSize} bytes plus a
     * shorter last one. One instance per write; used by one stage at a time, so no locking.
     */
    private static final class Coalescer {
        private final int chunkSize;
        private Buffer pending = Buffer.buffer();

        Coalescer(int chunkSize) {
            this.chunkSize = chunkSize;
        }

        /** Adds {@code b}; returns the chunks it completed (possibly none). */
        List<Buffer> add(Buffer b) {
            List<Buffer> full = new ArrayList<>();
            int pos = 0;
            while (pos < b.length()) {
                int take = Math.min(chunkSize - pending.length(), b.length() - pos);
                pending.appendBuffer(b, pos, take);
                pos += take;
                if (pending.length() == chunkSize) {
                    full.add(pending);
                    pending = Buffer.buffer();
                }
            }
            return full;
        }

        /** What is left after the last Buffer: one short chunk, or nothing. */
        List<Buffer> rest() {
            return pending.length() == 0 ? List.of() : List.of(pending);
        }
    }
}
