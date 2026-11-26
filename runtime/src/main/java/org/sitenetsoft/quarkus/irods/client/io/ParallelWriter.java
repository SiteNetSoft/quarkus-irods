package org.sitenetsoft.quarkus.irods.client.io;

// The protocol (primary open, secondaries joining with the replica token and replica number,
// secondaries closing without updates, primary closing last) adapted from irods4j
// IRODSDataObjectOutputStream.java and IRODSDataObjectStream.java (BSD-3-Clause).

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.sitenetsoft.quarkus.irods.client.IrodsException;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;
import org.sitenetsoft.quarkus.irods.client.internal.ErrorMapping;
import org.sitenetsoft.quarkus.irods.client.internal.Keywords;
import org.sitenetsoft.quarkus.irods.client.internal.Kvp;
import org.sitenetsoft.quarkus.irods.client.model.OpenMode;
import org.sitenetsoft.quarkus.irods.client.model.Range;
import org.sitenetsoft.quarkus.irods.client.model.WriteResult;
import org.sitenetsoft.quarkus.irods.client.pool.IrodsPool;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.smallrye.mutiny.CompositeException;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.subscription.Cancellable;
import io.vertx.core.buffer.Buffer;

/**
 * Writes one data object over several connections at once, each connection writing its own
 * contiguous range of the bytes.
 * <p>
 * <b>Protocol.</b> iRODS lets several agents write the same replica when they share its
 * <i>replica token</i>:
 * <ol>
 * <li>The primary stream opens the object with O_WRONLY|O_CREAT|O_TRUNC; the open reply carries
 * the replica token and the replica number.</li>
 * <li>Only then the secondary streams open the same object, without O_CREAT or O_TRUNC, passing
 * REPLICA_TOKEN and REPL_NUM so the server attaches them to the replica the primary holds.</li>
 * <li>Every stream seeks to its range's offset and writes its range; all ranges run at once.</li>
 * <li>Each secondary closes after its range with update_size, update_status and
 * compute_checksum all false: the replica is not finished yet.</li>
 * <li>Once every secondary closed successfully, the primary closes last with update_size and
 * update_status true (the catalog takes the size and marks the replica good), and
 * compute_checksum if asked.</li>
 * </ol>
 * <b>Ranges.</b> {@code size} is cut into {@code streams} contiguous ranges of
 * {@code size / streams} bytes; the last range also takes the remainder. A stream is never opened
 * for an empty range: if {@code size < streams}, there are only {@code size} streams of one byte
 * each, and {@code size == 0} opens the primary alone, writes nothing (the source is not asked)
 * and creates an empty object. Each range's source must emit exactly the range's length; more or
 * fewer bytes fail the write (SYS_COPY_LEN_ERR).
 * <p>
 * <b>Failure.</b> If anything fails (an open, a source, a write, a secondary close), the other
 * ranges are stopped (their sources cancelled), every stream still open, the primary included, is
 * {@link IrodsDataObjectStream#abandon abandoned}: its connection is dropped without a close, and
 * the write fails with the first error. The server agents then finalize the replica as stale and
 * unlock it, so the same user can overwrite or remove the object (ruling R10); a close with
 * update_status=false would leave it locked. The primary is never closed with update_status on
 * failure, so the replica is never marked good.
 * <p>
 * <b>Connections.</b> All connections are taken at once with {@link IrodsPool#withConnections}
 * (all or nothing, so two parallel writes on a small pool cannot deadlock) and given back when
 * the whole write has ended. That Uni is never cancelled once the write has started, because
 * releasing a connection while one of its replica opens is still running would leave that
 * replica open. Cancelling the returned Uni instead stops the ranges like a failure does; the
 * streams are abandoned and the connections evicted in the background.
 */
public final class ParallelWriter {

    private ParallelWriter() {
    }

    /**
     * The ranges for {@code size} bytes in at most {@code streams} streams: contiguous, from 0, the
     * last one taking the remainder, none empty (one empty range for {@code size == 0}).
     */
    static List<Range> ranges(long size, int streams) {
        int n = (int) Math.max(1, Math.min(streams, size));
        long base = size / n;
        List<Range> ranges = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            long offset = i * base;
            long length = i == n - 1 ? size - offset : base;
            ranges.add(new Range(offset, length));
        }
        return ranges;
    }

    /**
     * @param size the object's size; the ranges cover {@code [0, size)}
     * @param source the bytes of one range, asked once per range
     * @param streams the most streams (connections) to use; checked by the caller
     * @param resource the resource to create the object on (DEST_RESC_NAME), or null
     * @param defaultResource used when {@code resource} is null (DEF_RESC_NAME), or null for the
     *            server's default
     * @param computeChecksum have the server compute the checksum when the primary closes
     */
    public static Uni<WriteResult> write(IrodsPool pool, ObjectMapper json, String logicalPath, long size,
            Function<Range, Multi<Buffer>> source, int streams, int chunkSize, String resource,
            String defaultResource, boolean computeChecksum) {
        return Uni.createFrom().deferred(() -> {
            Run run = new Run(json, logicalPath, size, ranges(size, streams), source, chunkSize, resource,
                    defaultResource, computeChecksum);
            AtomicReference<Cancellable> inner = new AtomicReference<>();
            return Uni.createFrom().<WriteResult>emitter(emitter -> inner.set(
                    pool.withConnections(run.ranges.size(), run::start).subscribe().with(emitter::complete,
                            emitter::fail)))
                    .onCancellation().invoke(() -> {
                        // Not started yet (still waiting for connections): nothing was sent, so
                        // leaving the queue is safe. Started: let it run to its end, stopped.
                        if (run.cancel()) {
                            Cancellable waiting = inner.get();
                            if (waiting != null) {
                                waiting.cancel();
                            }
                        }
                    });
        });
    }

    /** The state of one parallel write. */
    private static final class Run {
        private final ObjectMapper json;
        private final String logicalPath;
        private final long size;
        private final List<Range> ranges;
        private final Function<Range, Multi<Buffer>> source;
        private final int chunkSize;
        private final String resource;
        private final String defaultResource;
        private final boolean computeChecksum;

        /** Every stream that got opened, primary first; all must be closed one way or another. */
        private final List<IrodsDataObjectStream> opened = new ArrayList<>();
        /** Failed by {@link #cancel()}; stops the range writes. */
        private final CompletableFuture<Long> stop = new CompletableFuture<>();
        // Guarded by "this".
        private boolean started;
        private boolean cancelled;

        Run(ObjectMapper json, String logicalPath, long size, List<Range> ranges, Function<Range, Multi<Buffer>> source,
                int chunkSize, String resource, String defaultResource, boolean computeChecksum) {
            this.json = json;
            this.logicalPath = logicalPath;
            this.size = size;
            this.ranges = ranges;
            this.source = source;
            this.chunkSize = chunkSize;
            this.resource = resource;
            this.defaultResource = defaultResource;
            this.computeChecksum = computeChecksum;
        }

        /**
         * Marks the write cancelled and stops the range writes. Returns true if it had not started
         * yet, so the wait for connections may simply be cancelled.
         */
        boolean cancel() {
            boolean notStarted;
            synchronized (this) {
                cancelled = true;
                notStarted = !started;
            }
            stop.completeExceptionally(new CancellationException("writeParallel was cancelled"));
            return notStarted;
        }

        private synchronized boolean isCancelled() {
            return cancelled;
        }

        /** Runs the whole write on {@code connections}, one per range; ends only when every stream is closed. */
        Uni<WriteResult> start(List<IrodsConnection> connections) {
            synchronized (this) {
                if (cancelled) {
                    return Uni.createFrom().failure(new CancellationException("writeParallel was cancelled"));
                }
                started = true;
            }
            return openPrimary(connections.get(0))
                    .flatMap(primary -> openSecondaries(primary, connections)
                            .flatMap(secondaries -> writeRanges(primary, secondaries))
                            .flatMap(ignored -> closePrimary(primary)))
                    .onFailure().recoverWithUni(this::abort);
        }

        private Uni<IrodsDataObjectStream> openPrimary(IrodsConnection conn) {
            // destRescName: the resource the new object (replica) goes to.
            Kvp keywords = new Kvp();
            if (resource != null) {
                keywords.put(Keywords.DEST_RESC_NAME, resource);
            } else if (defaultResource != null) {
                keywords.put(Keywords.DEF_RESC_NAME, defaultResource);
            }
            // No resource named: a whole-object put, so an existing object is overwritten in its
            // existing replica, never given a second one (see IrodsDataObjectStream.PUT_OPR).
            int oprType = resource == null ? IrodsDataObjectStream.PUT_OPR : IrodsDataObjectStream.NO_OPR_TYPE;
            return IrodsDataObjectStream.openBorrowed(conn, json, logicalPath, OpenMode.WRITE_TRUNCATE,
                    keywords.build(), oprType).invoke(this::remember);
        }

        /**
         * Opens one secondary per further range, all at once. Waits for every open to end (none is
         * cancelled, so every replica that opens is remembered and later closed), then fails with
         * the first open failure if there was one.
         */
        private Uni<List<IrodsDataObjectStream>> openSecondaries(IrodsDataObjectStream primary,
                List<IrodsConnection> connections) {
            if (ranges.size() == 1) {
                return Uni.createFrom().item(List.of());
            }
            if (primary.replicaToken() == null || primary.replicaToken().isEmpty()) {
                // Fail closed: without the token a secondary cannot join this replica.
                return Uni.createFrom().failure(error(IRODSErrorCodes.SYS_INTERNAL_ERR,
                        "The primary open reply has no replica_token; cannot write in parallel"));
            }
            List<Uni<IrodsDataObjectStream>> opens = new ArrayList<>();
            for (int i = 1; i < ranges.size(); i++) {
                // O_RDWR without O_CREAT/O_TRUNC: the object exists (the primary created it) and
                // must not be emptied again. The token and replica number attach this agent to
                // the replica the primary has open.
                Kvp keywords = new Kvp()
                        .put(Keywords.REPLICA_TOKEN, primary.replicaToken())
                        .put(Keywords.REPL_NUM, String.valueOf(primary.replicaNumber()));
                opens.add(IrodsDataObjectStream.openBorrowed(connections.get(i), json, logicalPath,
                        OpenMode.READ_WRITE, keywords.build(), IrodsDataObjectStream.NO_OPR_TYPE)
                        .invoke(this::remember));
            }
            return Uni.join().all(opens).andCollectFailures()
                    // andCollectFailures wraps several failures in a CompositeException; report the first.
                    .onFailure(CompositeException.class)
                    .transform(failure -> ((CompositeException) failure).getCauses().get(0));
        }

        /**
         * Writes every range at once on its own stream. The first failure cancels the other ranges
         * (and their sources); so does a cancellation of the whole write ({@link #stop}).
         */
        private Uni<Long> writeRanges(IrodsDataObjectStream primary, List<IrodsDataObjectStream> secondaries) {
            if (isCancelled()) {
                return Uni.createFrom().failure(new CancellationException("writeParallel was cancelled"));
            }
            List<Uni<Long>> writes = new ArrayList<>();
            writes.add(writeRange(primary, ranges.get(0), false));
            for (int i = 1; i < ranges.size(); i++) {
                writes.add(writeRange(secondaries.get(i - 1), ranges.get(i), true));
            }
            Uni<Long> all = Uni.join().all(writes).andFailFast()
                    .map(written -> written.stream().mapToLong(Long::longValue).sum());
            // Whichever comes first: all ranges done, a range failed, or the write was cancelled.
            return Uni.combine().any().of(all, Uni.createFrom().completionStage(stop));
        }

        /** Seeks to the range, writes exactly its bytes, and closes a secondary without updates. */
        private Uni<Long> writeRange(IrodsDataObjectStream stream, Range range, boolean secondary) {
            Uni<Long> positioned = range.offset() == 0 ? Uni.createFrom().item(0L)
                    : stream.seek(range.offset(), IrodsDataObjectStream.SEEK_SET);
            return positioned
                    .flatMap(position -> {
                        if (position != range.offset()) {
                            // Fail closed: writing here would put the bytes in the wrong place.
                            return Uni.createFrom().<Long>failure(error(IRODSErrorCodes.SYS_INTERNAL_ERR,
                                    "Seek to " + range.offset() + " landed at " + position));
                        }
                        return DataObjectWriter.writeChunks(stream, exactly(range), chunkSize);
                    })
                    .call(written -> secondary ? stream.close(false, false, false) : Uni.createFrom().voidItem());
        }

        /**
         * The range's bytes from the source, failing (SYS_COPY_LEN_ERR) as soon as the source emits
         * more than the range's length, or completes with fewer. An empty range does not ask the source.
         */
        private Multi<Buffer> exactly(Range range) {
            if (range.length() == 0) {
                return Multi.createFrom().empty();
            }
            return Multi.createFrom().deferred(() -> {
                AtomicLong seen = new AtomicLong();
                return source.apply(range)
                        .onItem().invoke(b -> {
                            if (seen.addAndGet(b.length()) > range.length()) {
                                throw rangeLengthError(range, "more than");
                            }
                        })
                        .onCompletion().invoke(() -> {
                            if (seen.get() != range.length()) {
                                throw rangeLengthError(range, "only " + seen.get() + " bytes of");
                            }
                        });
            });
        }

        /** All secondaries closed: the primary closes last, making the replica good. */
        private Uni<WriteResult> closePrimary(IrodsDataObjectStream primary) {
            if (isCancelled()) {
                // Cancelled after the last range: do not finish an object nobody waits for.
                return Uni.createFrom().failure(new CancellationException("writeParallel was cancelled"));
            }
            return primary.closeThen(true, true, computeChecksum,
                    conn -> computeChecksum ? DataObjectWriter.storedChecksum(conn, logicalPath)
                            : Uni.createFrom().<String>nullItem())
                    .map(checksum -> new WriteResult(logicalPath, size, primary.replicaNumber(), checksum));
        }

        /**
         * Abandons every stream not closed yet (drops its connection without a close, so the
         * replica is not marked good and the agents unlock it as stale), then fails with
         * {@code failure}. A stream still writing is dropped at once; its connection is never used
         * again, so the late reply harms nothing. A secondary whose close is still in flight has
         * its connection dropped too: otherwise {@code withConnections} would give that connection
         * back to the pool with the close pending (and a failing close would later break it under
         * another caller). Secondaries whose close has finished keep their connections.
         * {@code withConnections} evicts the dropped connections on release.
         */
        private Uni<WriteResult> abort(Throwable failure) {
            List<IrodsDataObjectStream> toAbandon;
            synchronized (this) {
                toAbandon = new ArrayList<>(opened);
            }
            for (IrodsDataObjectStream stream : toAbandon) {
                stream.abandon(); // not closed yet: drop without a close; otherwise does nothing
                if (!stream.closeFinished()) {
                    // Abandoned just now, or a secondary close still in flight: drop it (again).
                    stream.dropConnection();
                }
            }
            return Uni.createFrom().failure(failure);
        }

        private synchronized void remember(IrodsDataObjectStream stream) {
            opened.add(stream);
        }
    }

    private static IrodsException rangeLengthError(Range range, String what) {
        return error(IRODSErrorCodes.SYS_COPY_LEN_ERR, "The source of range [offset " + range.offset() + ", length "
                + range.length() + "] emitted " + what + " the range's length");
    }

    private static IrodsException error(int code, String message) {
        return new IrodsException(code, ErrorMapping.codeName(code), message, List.of());
    }
}
