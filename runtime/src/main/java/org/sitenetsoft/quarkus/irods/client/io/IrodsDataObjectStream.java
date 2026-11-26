package org.sitenetsoft.quarkus.irods.client.io;

// Adapted from irods4j IRODSDataObjectStream.java and IRODSApi.java (BSD-3-Clause): the request
// layouts of rcReplicaOpen, rcReplicaClose, rcDataObjRead, rcDataObjWrite and rcDataObjLseek.

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.irods.irods4j.low_level.protocol.packing_instructions.BinBytesBuf_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.DataObjInp_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.FileLseekOut_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.KeyValPair_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.OpenedDataObjInp_PI;
import org.sitenetsoft.quarkus.irods.client.IrodsException;
import org.sitenetsoft.quarkus.irods.client.connection.ApiNumbers;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;
import org.sitenetsoft.quarkus.irods.client.internal.ErrorMapping;
import org.sitenetsoft.quarkus.irods.client.internal.HandOff;
import org.sitenetsoft.quarkus.irods.client.internal.Kvp;
import org.sitenetsoft.quarkus.irods.client.model.OpenMode;
import org.sitenetsoft.quarkus.irods.client.pool.PooledConnection;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.smallrye.mutiny.Uni;
import io.vertx.core.buffer.Buffer;

/**
 * One open replica of a data object, bound to one pooled connection. The connection is held from
 * {@link #open} until {@link #close} has its reply, then given back to the pool exactly once. (A
 * stream opened with {@link #openBorrowed} leaves the release to whoever lent the connection.)
 * <p>
 * The server identifies the open replica by an L1 descriptor ({@link #fd()}), valid only on the
 * connection that opened it, so every call of this stream uses that same connection. Calls may be
 * made one after another; the connection sends them in order and never more than one at a time.
 * <p>
 * Results arrive on the connection's event loop; this class does not move them to the caller's
 * context ({@code IrodsClient.read} and {@code write} do).
 */
public final class IrodsDataObjectStream {

    /** lseek whence values (POSIX): from the start, from the current position, from the end. */
    public static final int SEEK_SET = 0;
    public static final int SEEK_CUR = 1;
    public static final int SEEK_END = 2;

    /** DataObjInp_PI.oprType for an ordinary open (the server decides from the open flags). */
    public static final int NO_OPR_TYPE = 0;
    /**
     * DataObjInp_PI.oprType PUT_OPR (1, iRODS dataObjInpOut.h): "this open replaces the whole data
     * object". For an object that already exists, the server then writes one of its existing
     * replicas instead of creating a new replica on the resource it resolves for a create (which
     * would leave two replicas with different content). The icommands' iput sends it.
     */
    public static final int PUT_OPR = 1;

    private final IrodsConnection conn;
    /** Gives the connection back after the close (a no-op for a borrowed connection). */
    private final Runnable release;
    private final ObjectMapper json;
    private final int fd;
    private final int replicaNumber;
    private final String replicaToken;
    /** Set by the first close; afterwards every call fails. */
    private final AtomicBoolean closed = new AtomicBoolean();
    /** Set when a close has had its reply (or failed), just before the connection is released. */
    private volatile boolean closeFinished;

    private IrodsDataObjectStream(IrodsConnection conn, Runnable release, ObjectMapper json, int fd,
            int replicaNumber, String replicaToken) {
        this.conn = conn;
        this.release = release;
        this.json = json;
        this.fd = fd;
        this.replicaNumber = replicaNumber;
        this.replicaToken = replicaToken;
    }

    /**
     * Takes a connection from {@code acquire} and opens the replica on it (rcReplicaOpen). If the
     * open fails the connection is released and the Uni fails.
     * <p>
     * The open is never abandoned half-way, and the opened stream is never lost: if the
     * subscriber cancels, the acquire and open still run to their end, and a replica that did get
     * opened but did not reach the subscriber is given up: a read is closed (without updating
     * anything) and its connection released; a write is {@link #abandon abandoned}, so the replica
     * is not left locked. See {@link HandOff}.
     *
     * @param deliverOn where to deliver the stream or the failure (the caller's context), or null
     *            for the connection's event loop
     */
    public static Uni<IrodsDataObjectStream> open(Uni<PooledConnection> acquire, ObjectMapper json, String logicalPath,
            OpenMode mode, KeyValPair_PI keywords, Executor deliverOn) {
        return open(acquire, json, logicalPath, mode, keywords, NO_OPR_TYPE, deliverOn);
    }

    /** As above, with an explicit DataObjInp_PI.oprType ({@link #NO_OPR_TYPE} or {@link #PUT_OPR}). */
    public static Uni<IrodsDataObjectStream> open(Uni<PooledConnection> acquire, ObjectMapper json, String logicalPath,
            OpenMode mode, KeyValPair_PI keywords, int oprType, Executor deliverOn) {
        Uni<IrodsDataObjectStream> work = acquire
                .flatMap(pooled -> openOn(pooled.connection(), pooled::release, json, logicalPath, mode, keywords,
                        oprType));
        return HandOff.handOff(work, deliverOn, stream -> {
            if (mode == OpenMode.READ) {
                stream.close(false, false, false).subscribe().with(ignored -> {
                }, ignored -> {
                });
            } else {
                stream.abandon();
            }
        });
    }

    /**
     * Opens the replica on a connection the caller borrowed and gives back itself (as
     * {@code IrodsPool.withConnections} does): neither a failed open nor {@link #close} releases
     * it. A connection whose open reply cannot be understood is still marked broken, so the pool
     * drops it when the caller releases it.
     * <p>
     * Unlike {@link #open}, there is no guarded hand-off: the caller must not cancel this open,
     * and must close the stream it gets.
     */
    static Uni<IrodsDataObjectStream> openBorrowed(IrodsConnection conn, ObjectMapper json, String logicalPath,
            OpenMode mode, KeyValPair_PI keywords, int oprType) {
        return openOn(conn, () -> {
        }, json, logicalPath, mode, keywords, oprType);
    }

    private static Uni<IrodsDataObjectStream> openOn(IrodsConnection conn, Runnable release, ObjectMapper json,
            String logicalPath, OpenMode mode, KeyValPair_PI keywords, int oprType) {
        DataObjInp_PI input = new DataObjInp_PI();
        input.objPath = logicalPath;
        // Mode of a newly created physical file (rw for the server's service account only), and
        // "size unknown", as irods4j sends them.
        input.createMode = 0600;
        input.dataSize = -1;
        input.openFlags = mode.flags();
        input.oprType = oprType;
        input.KeyValPair_PI = keywords;
        return conn.request(ApiNumbers.REPLICA_OPEN, input, Buffer.buffer())
                // The open failed: nothing is open on the server, so the connection simply goes
                // back (the pool drops it if the failure broke it).
                .onFailure().invoke(release)
                .map(reply -> {
                    // intInfo is the L1 descriptor. The body is a BinBytesBuf_PI holding JSON that
                    // describes the open replica: {"replica_token": "...", "data_object_info":
                    // {"replica_number": n, ...}, ...}.
                    try {
                        JsonNode info = readJson(json, reply.body(BinBytesBuf_PI.class).buf);
                        JsonNode replicaNumber = info.path("data_object_info").path("replica_number");
                        if (!replicaNumber.isIntegralNumber() || !replicaNumber.canConvertToInt()) {
                            // Fail closed: a missing number must not silently become replica 0.
                            // The reply itself is left out of the message: its replica_token
                            // grants write access to the open replica and must not reach logs.
                            throw protocolError("The replica open reply has no data_object_info.replica_number", null);
                        }
                        return new IrodsDataObjectStream(conn, release, json, reply.intInfo(), replicaNumber.asInt(),
                                info.path("replica_token").asText(null));
                    } catch (RuntimeException e) {
                        // The replica is open but we cannot describe it. Fail closed: drop the
                        // connection, which makes the server agent close the descriptor.
                        conn.markBroken();
                        release.run();
                        // Always an IrodsException, so callers that catch IrodsException see it.
                        throw e instanceof IrodsException ie ? ie
                                : protocolError("Cannot read the replica open reply", e);
                    }
                });
    }

    /**
     * Reads up to {@code len} bytes at the current position (rcDataObjRead). Completes with an
     * empty Buffer at the end of the object.
     */
    public Uni<Buffer> read(int len) {
        return Uni.createFrom().deferred(() -> {
            requireOpen();
            if (len < 0) {
                throw new IllegalArgumentException("len must not be negative: " + len);
            }
            OpenedDataObjInp_PI input = opened();
            input.len = len;
            // The reply's intInfo is the number of bytes read (a negative one already failed as an
            // iRODS error); the bytes are its binary section. Fail closed if the server claims
            // more bytes than it sent, or more than we asked for.
            return conn.request(ApiNumbers.DATA_OBJ_READ, input, Buffer.buffer()).map(reply -> {
                int count = reply.intInfo();
                if (count > reply.bytes().length() || count > len) {
                    throw lengthError("Read reply claims " + count + " bytes but carries " + reply.bytes().length()
                            + " (asked for " + len + ")");
                }
                return count < reply.bytes().length() ? reply.bytes().getBuffer(0, count) : reply.bytes();
            });
        });
    }

    /** Writes all of {@code b} at the current position (rcDataObjWrite); completes with the bytes written. */
    public Uni<Integer> write(Buffer b) {
        return Uni.createFrom().deferred(() -> {
            requireOpen();
            OpenedDataObjInp_PI input = opened();
            input.len = b.length();
            // The data travels as the request's binary section; intInfo of the reply is the count.
            // Anything but the full length is a failure: the caller's bytes would be lost unseen.
            return conn.request(ApiNumbers.DATA_OBJ_WRITE, input, b).map(reply -> {
                if (reply.intInfo() != b.length()) {
                    throw lengthError("Short write: the server took " + reply.intInfo() + " of " + b.length() + " bytes");
                }
                return reply.intInfo();
            });
        });
    }

    /**
     * Moves the read/write position (rcDataObjLseek); {@code whence} is {@link #SEEK_SET},
     * {@link #SEEK_CUR} or {@link #SEEK_END}. Completes with the new position.
     */
    public Uni<Long> seek(long offset, int whence) {
        return Uni.createFrom().deferred(() -> {
            requireOpen();
            OpenedDataObjInp_PI input = opened();
            input.offset = offset;
            input.whence = whence;
            return conn.request(ApiNumbers.DATA_OBJ_LSEEK, input, Buffer.buffer())
                    .map(reply -> reply.body(FileLseekOut_PI.class).offset);
        });
    }

    /**
     * Closes the replica (rcReplicaClose) and then releases the connection. A finished write
     * closes with {@code updateSize} and {@code updateStatus} true, so the catalog gets the new
     * size and the replica becomes good. A read closes with all false. A second close fails with
     * {@link IllegalStateException}.
     * <p>
     * Do not end a failed or unwanted write with a close whose flags are false: the server then
     * leaves the replica intermediate and locked (status 2) until an administrator fixes it. Call
     * {@link #abandon()} instead.
     */
    public Uni<Void> close(boolean updateSize, boolean updateStatus, boolean computeChecksum) {
        return closeThen(updateSize, updateStatus, computeChecksum, conn -> Uni.createFrom().voidItem());
    }

    /**
     * As {@link #close}, then runs {@code next} on the same connection before releasing it (used
     * to read the checksum the close computed).
     * <p>
     * Like the open, the close is not abandoned when its subscriber cancels: it runs to the end,
     * so the connection is always released, and released after the server answered. If the close
     * itself fails, the server may still hold the descriptor, so the connection is marked broken
     * and the pool drops it instead of reusing it.
     */
    <T> Uni<T> closeThen(boolean updateSize, boolean updateStatus, boolean computeChecksum,
            Function<IrodsConnection, Uni<T>> next) {
        return Uni.createFrom().deferred(() -> {
            if (!closed.compareAndSet(false, true)) {
                return Uni.createFrom().failure(new IllegalStateException("Stream is already closed"));
            }
            // rcReplicaClose takes a BinBytesBuf_PI holding JSON with the descriptor and what the
            // server should do on close.
            Map<String, Object> options = new LinkedHashMap<>();
            options.put("fd", fd);
            options.put("update_size", updateSize);
            options.put("update_status", updateStatus);
            options.put("compute_checksum", computeChecksum);
            options.put("send_notifications", true);
            options.put("preserve_replica_state_table", false);
            BinBytesBuf_PI input = new BinBytesBuf_PI();
            input.buf = writeJson(json, options);
            input.buflen = input.buf.getBytes(StandardCharsets.UTF_8).length;

            Uni<T> work = conn.request(ApiNumbers.REPLICA_CLOSE, input, Buffer.buffer())
                    .onFailure().invoke(conn::markBroken)
                    .flatMap(reply -> next.apply(conn))
                    .onTermination().invoke(() -> {
                        closeFinished = true;
                        release.run();
                    });
            // Subscribed here, not by the caller, so a cancellation cannot stop it half-way.
            return Uni.createFrom().emitter(emitter -> work.subscribe().with(emitter::complete, emitter::fail));
        });
    }

    /**
     * Gives up a write without closing the replica (ruling R10): the connection is dropped
     * ({@code markBroken} closes the socket at once and fails anything pending) and released, so
     * the pool evicts it. The server agent then exits, and its cleanup finalizes the replica it
     * had open as stale and unlocks it, so the same user can overwrite or remove the object. A
     * rcReplicaClose with update_status=false would instead leave the replica intermediate and
     * locked (status 2) until an admin fixes it.
     * <p>
     * Dropping while a request is still in flight is safe: the connection is never used again, so
     * its late reply cannot reach another request, and the agent sees the closed socket.
     * Does nothing if the stream is already closed or being closed.
     * <p>
     * The agent's cleanup runs after it notices the closed socket, so the replica is unlocked a
     * moment later, not when this method returns; an immediate retry may briefly see
     * HIERARCHY_ERROR. Use it for a write you opened with {@code IrodsClient.open}; for a read,
     * a plain {@link #close} is enough.
     */
    public void abandon() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        conn.markBroken();
        release.run();
    }

    /** True once a {@link #close} has ended (reply or failure). An abandoned stream never gets there. */
    boolean closeFinished() {
        return closeFinished;
    }

    /**
     * Drops the connection without changing the stream's state. For a borrowed connection whose
     * close is still in flight when its lender gives up: the connection must not go back to the
     * pool with that request pending (the pool evicts it instead).
     */
    void dropConnection() {
        conn.markBroken();
    }

    /** True once {@link #close} or {@link #abandon} was called (whether or not it has finished). */
    boolean isClosed() {
        return closed.get();
    }

    /** The token another stream passes to open this same replica for a parallel write. */
    public String replicaToken() {
        return replicaToken;
    }

    public int replicaNumber() {
        return replicaNumber;
    }

    /** The server's L1 descriptor of the open replica. */
    public int fd() {
        return fd;
    }

    private void requireOpen() {
        if (closed.get()) {
            throw new IllegalStateException("Stream is closed");
        }
    }

    /** The OpenedDataObjInp_PI that read, write and lseek send: the descriptor and no keywords. */
    private OpenedDataObjInp_PI opened() {
        OpenedDataObjInp_PI input = new OpenedDataObjInp_PI();
        input.l1descInx = fd;
        input.KeyValPair_PI = new Kvp().build();
        return input;
    }

    private static IrodsException lengthError(String message) {
        int code = IRODSErrorCodes.SYS_COPY_LEN_ERR;
        return new IrodsException(code, ErrorMapping.codeName(code), message, List.of());
    }

    private static IrodsException protocolError(String message, Throwable cause) {
        int code = IRODSErrorCodes.SYS_INTERNAL_ERR;
        var e = new IrodsException(code, ErrorMapping.codeName(code), message, List.of());
        if (cause != null) {
            e.initCause(cause);
        }
        return e;
    }

    private static JsonNode readJson(ObjectMapper json, String text) {
        try {
            return json.readTree(text);
        } catch (JsonProcessingException e) {
            // Jackson's message may quote the text, which holds the replica_token: keep it out.
            throw protocolError("Cannot parse the replica open reply as JSON", null);
        }
    }

    private static String writeJson(ObjectMapper json, Map<String, Object> value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot build the replica close request", e);
        }
    }
}
