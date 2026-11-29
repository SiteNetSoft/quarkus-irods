package org.sitenetsoft.quarkus.irods.client;

// Request layouts adapted from irods4j IRODSFilesystem.java and IRODSReplicas.java (BSD-3-Clause)

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.irods.irods4j.low_level.protocol.packing_instructions.ModAVUMetadataInp_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.ModAccessControlInp_PI;
import org.sitenetsoft.quarkus.irods.client.model.AclOperation;
import org.sitenetsoft.quarkus.irods.client.model.Avu;
import org.sitenetsoft.quarkus.irods.client.model.AvuOperation;
import org.sitenetsoft.quarkus.irods.client.model.IrodsEntity;
import org.sitenetsoft.quarkus.irods.client.model.Permission;
import org.irods.irods4j.low_level.protocol.packing_instructions.BinBytesBuf_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.CollInpNew_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.DataObjCopyInp_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.DataObjInp_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.RodsObjStat_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.GenQueryOut_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.SpecificQueryInp_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.SqlResult_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.STR_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.ExecCmdOut_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.ExecMyRuleInp_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.MsParamArray_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.MsParam_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.RHostAddr_PI;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.ApiNumbers;
import org.sitenetsoft.quarkus.irods.client.connection.ConnectionInfo;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;
import org.sitenetsoft.quarkus.irods.client.internal.GenQuery2;
import org.sitenetsoft.quarkus.irods.client.internal.Keywords;
import org.sitenetsoft.quarkus.irods.client.internal.Kvp;
import org.sitenetsoft.quarkus.irods.client.internal.Listing;
import org.sitenetsoft.quarkus.irods.client.io.DataObjectReader;
import org.sitenetsoft.quarkus.irods.client.io.DataObjectWriter;
import org.sitenetsoft.quarkus.irods.client.io.IrodsDataObjectStream;
import org.sitenetsoft.quarkus.irods.client.io.ParallelWriter;
import org.sitenetsoft.quarkus.irods.client.model.ChecksumOptions;
import org.sitenetsoft.quarkus.irods.client.model.CopyOptions;
import org.sitenetsoft.quarkus.irods.client.model.GenQuery2Result;
import org.sitenetsoft.quarkus.irods.client.model.IrodsDataObjectStat;
import org.sitenetsoft.quarkus.irods.client.model.IrodsEntry;
import org.sitenetsoft.quarkus.irods.client.model.IrodsObjectType;
import org.sitenetsoft.quarkus.irods.client.model.ListOptions;
import org.sitenetsoft.quarkus.irods.client.model.OpenMode;
import org.sitenetsoft.quarkus.irods.client.model.OpenOptions;
import org.sitenetsoft.quarkus.irods.client.model.QueryOptions;
import org.sitenetsoft.quarkus.irods.client.model.Range;
import org.sitenetsoft.quarkus.irods.client.model.ReadOptions;
import org.sitenetsoft.quarkus.irods.client.model.RemoveOptions;
import org.sitenetsoft.quarkus.irods.client.model.RuleOptions;
import org.sitenetsoft.quarkus.irods.client.model.RuleResult;
import org.sitenetsoft.quarkus.irods.client.model.SpecificQueryResult;
import org.sitenetsoft.quarkus.irods.client.model.TouchOptions;
import org.sitenetsoft.quarkus.irods.client.model.WriteOptions;
import org.sitenetsoft.quarkus.irods.client.model.WriteResult;
import org.sitenetsoft.quarkus.irods.client.pool.IrodsConnector;
import org.sitenetsoft.quarkus.irods.client.pool.IrodsPool;
import org.sitenetsoft.quarkus.irods.client.pool.PoolStats;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/**
 * Non-blocking iRODS client. Every call takes a connection from the pool for the length of that
 * one call, so concurrent calls use different connections.
 * <p>
 * <b>Threads.</b> The pool works on its own event-loop context. If a call is subscribed from a
 * Vert.x context, its result is delivered back on that same context; if it is subscribed from a
 * plain thread, the result arrives on whatever thread completes it.
 * <p>
 * <b>Paths.</b> Logical paths must be absolute ("/zone/home/..."). A null, blank or relative path
 * fails the Uni with {@link IllegalArgumentException} before anything is sent.
 * <p>
 * Prefer {@link #closeAsync()} to {@link #close()}.
 */
public final class IrodsClient implements AutoCloseable {

    // iRODS object types in RodsObjStat_PI.objType (objType_t in rodsType.h).
    private static final int DATA_OBJ_T = 1;
    private static final int COLL_OBJ_T = 2;

    /** Rows per specific-query page; the server's own page limit (MAX_SQL_ROWS) is 256. */
    private static final int SPECIFIC_QUERY_PAGE_ROWS = 256;

    private final IrodsClientOptions options;
    /** The output name that asks the server to return the rule's stdout and stderr buffers. */
    private static final String RULE_EXEC_OUT = "ruleExecOut";
    private static final Pattern RULE_VARIABLE = Pattern.compile("\\*[A-Za-z0-9_]+");

    private final PiCodec codec;
    private final IrodsConnector connector;
    private final IrodsPool pool;

    /** Info of the connection that most recently finished logging in; null before the first one. */
    private volatile ConnectionInfo serverInfo;

    /**
     * True: results go back to the caller's Vert.x context (R8). False only for the view the
     * blocking client uses, see {@link #withoutCallerHop}.
     */
    private final boolean hopToCaller;
    /** The client that owns the pool and the login info; this one, unless this is a view. */
    private final IrodsClient origin;

    private IrodsClient(Vertx vertx, IrodsClientOptions options, IrodsAuthenticator authenticator) {
        this.hopToCaller = true;
        this.origin = this;
        this.codec = new PiCodec();
        this.options = options;
        this.connector = new IrodsConnector(vertx, options, codec, authenticator);
        this.pool = new IrodsPool(vertx, options.pool(),
                () -> connector.connect().invoke(conn -> serverInfo = conn.info()),
                // A cheap catalog query proving an idle connection still works end to end.
                conn -> GenQuery2.execute(conn, "select ZONE_NAME where ZONE_TYPE = 'local'", null)
                        .replaceWithVoid());
    }

    /** A view of {@code origin} sharing its pool and connector, with the caller hop switched off. */
    private IrodsClient(IrodsClient origin) {
        this.hopToCaller = false;
        this.origin = origin;
        this.codec = origin.codec;
        this.options = origin.options;
        this.connector = origin.connector;
        this.pool = origin.pool;
    }

    /**
     * A view of this client that delivers results wherever they complete, without hopping to the
     * caller's Vert.x context. For {@link BlockingIrodsClient}: its caller waits on the result, and
     * on a worker or virtual-thread context the hop would queue behind that very wait (a deadlock).
     * Shares the pool; closing either closes the shared pool.
     */
    IrodsClient withoutCallerHop() {
        return hopToCaller ? new IrodsClient(this) : this;
    }

    /**
     * Creates a client. No connection is opened until the first call. {@code authenticator} is
     * asked for credentials whenever a pooled connection has to log in.
     */
    public static IrodsClient create(Vertx vertx, IrodsClientOptions options, IrodsAuthenticator authenticator) {
        return new IrodsClient(vertx, options, authenticator);
    }

    // ---- Data objects and collections ---------------------------------------------------------

    /** Stat of a data object or collection; fails with {@link IrodsNotFoundException} if there is none. */
    public Uni<IrodsDataObjectStat> stat(String logicalPath) {
        return call(() -> {
            requirePath(logicalPath);
            return pool.withConnection(conn -> statOn(conn, logicalPath));
        });
    }

    /** True if the path exists. Only "not found" means false; any other error propagates. */
    public Uni<Boolean> exists(String logicalPath) {
        return typeOf(logicalPath).map(type -> true)
                .onFailure(IrodsNotFoundException.class).recoverWithItem(false);
    }

    /** The kind of object at the path; fails with {@link IrodsNotFoundException} if there is none. */
    public Uni<IrodsObjectType> typeOf(String logicalPath) {
        return stat(logicalPath).map(IrodsDataObjectStat::type);
    }

    /**
     * Unlinks a data object (rcDataObjUnlink). {@code force} skips the trash. {@code recursive} has
     * no meaning for a data object; use {@link #removeCollection} for collections.
     */
    public Uni<Void> remove(String logicalPath, RemoveOptions opts) {
        return call(() -> {
            requirePath(logicalPath);
            DataObjInp_PI input = new DataObjInp_PI();
            input.objPath = logicalPath;
            // forceFlag on an unlink means "delete for good" (no trash).
            input.KeyValPair_PI = new Kvp().flagIf(opts.force(), Keywords.FORCE_FLAG).build();
            return pool.withConnection(conn -> conn.request(ApiNumbers.DATA_OBJ_UNLINK, input, Buffer.buffer()))
                    .replaceWithVoid();
        });
    }

    /** Renames or moves a data object or collection (rcDataObjRename). */
    public Uni<Void> rename(String from, String to) {
        return call(() -> {
            requirePath(from);
            requirePath(to);
            DataObjCopyInp_PI input = twoPaths(from, new Kvp(), to, new Kvp());
            return pool.withConnection(conn -> conn.request(ApiNumbers.DATA_OBJ_RENAME, input, Buffer.buffer()))
                    .replaceWithVoid();
        });
    }

    /**
     * Copies a data object on the server (rcDataObjCopy). If the destination exists and
     * {@code overwrite} is false, the server answers OVERWRITE_WITHOUT_FORCE_FLAG.
     */
    public Uni<Void> copy(String from, String to, CopyOptions opts) {
        return call(() -> {
            requirePath(from);
            requirePath(to);
            // The keywords describing the new object go on the destination half of the request.
            Kvp destination = new Kvp().flagIf(opts.overwrite(), Keywords.FORCE_FLAG);
            if (opts.destResource() != null) {
                destination.put(Keywords.DEST_RESC_NAME, opts.destResource());
            } else {
                putDefaultResource(destination);
            }
            DataObjCopyInp_PI input = twoPaths(from, new Kvp(), to, destination);
            return pool.withConnection(conn -> conn.request(ApiNumbers.DATA_OBJ_COPY, input, Buffer.buffer()))
                    .replaceWithVoid();
        });
    }

    /** Checksum of a data object (rcDataObjChksum), as the server writes it, e.g. "sha2:...". */
    public Uni<String> checksum(String logicalPath, ChecksumOptions opts) {
        return call(() -> {
            requirePath(logicalPath);
            DataObjInp_PI input = new DataObjInp_PI();
            input.objPath = logicalPath;
            // forceChksum (not forceFlag, which this API ignores) makes the server recompute the
            // checksum even if the catalog has one. verifyChksum makes it compare the computed value
            // with the stored one and fail on a mismatch.
            Kvp keywords = new Kvp()
                    .flagIf(opts.force(), Keywords.FORCE_CHKSUM)
                    .flagIf(opts.verify(), Keywords.VERIFY_CHKSUM);
            if (opts.replicaNumber() != null) {
                keywords.put(Keywords.REPL_NUM, String.valueOf(opts.replicaNumber()));
            }
            input.KeyValPair_PI = keywords.build();
            return pool.withConnection(conn -> conn.request(ApiNumbers.DATA_OBJ_CHKSUM, input, Buffer.buffer())
                    .flatMap(reply -> {
                        if (reply.body().length() > 0) {
                            return Uni.createFrom().item(reply.body(STR_PI.class).myStr);
                        }
                        // A successful verify answers with status only and no checksum string. The
                        // data object is now known to match, so read the stored value the plain way.
                        DataObjInp_PI plain = new DataObjInp_PI();
                        plain.objPath = logicalPath;
                        plain.KeyValPair_PI = opts.replicaNumber() == null ? new Kvp().build()
                                : new Kvp().put(Keywords.REPL_NUM, String.valueOf(opts.replicaNumber())).build();
                        return conn.request(ApiNumbers.DATA_OBJ_CHKSUM, plain, Buffer.buffer())
                                .map(r -> r.body(STR_PI.class).myStr);
                    }));
        });
    }

    /** Adds a replica on {@code resource} (rcDataObjRepl). */
    public Uni<Void> replicate(String logicalPath, String resource) {
        return call(() -> {
            requirePath(logicalPath);
            if (resource == null || resource.isBlank()) {
                throw new IllegalArgumentException("resource must not be blank");
            }
            DataObjInp_PI input = new DataObjInp_PI();
            input.objPath = logicalPath;
            input.KeyValPair_PI = new Kvp().put(Keywords.DEST_RESC_NAME, resource).build();
            return pool.withConnection(conn -> conn.request(ApiNumbers.DATA_OBJ_REPL, input, Buffer.buffer()))
                    .replaceWithVoid();
        });
    }

    /**
     * Sets the modification time (rcTouch); creates an empty data object if there is none, unless
     * {@code noCreate}.
     */
    public Uni<Void> touch(String logicalPath, TouchOptions opts) {
        return call(() -> {
            requirePath(logicalPath);
            // rcTouch takes a JSON document in a BinBytesBuf_PI:
            // {"logical_path": "...", "options": {"no_create": bool, "seconds_since_epoch": n}}
            Map<String, Object> touchOptions = new LinkedHashMap<>();
            touchOptions.put("no_create", opts.noCreate());
            if (opts.mtime() != null) {
                touchOptions.put("seconds_since_epoch", opts.mtime().getEpochSecond());
            }
            Map<String, Object> json = new LinkedHashMap<>();
            json.put("logical_path", logicalPath);
            json.put("options", touchOptions);
            BinBytesBuf_PI input = new BinBytesBuf_PI();
            try {
                input.buf = codec.json().writeValueAsString(json);
            } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
                throw new IllegalStateException("Cannot build the touch request", e);
            }
            input.buflen = input.buf.getBytes(StandardCharsets.UTF_8).length;
            return pool.withConnection(conn -> conn.request(ApiNumbers.TOUCH, input, Buffer.buffer()))
                    .replaceWithVoid();
        });
    }

    // ---- Streaming ----------------------------------------------------------------------------

    /**
     * Opens a replica for low-level reads, writes and seeks. The returned stream holds one pooled
     * connection until {@link IrodsDataObjectStream#close} has completed; always close it.
     * {@code opts.resource} and {@code opts.replicaNumber} pick the replica, {@code
     * opts.replicaToken} joins a replica another stream holds open for writing.
     * <p>
     * Threading: the returned Uni delivers the stream (or the open's failure) on the caller's
     * Vert.x context, like every other method. The stream's own calls ({@code read}, {@code
     * write}, {@code seek}, {@code close}) do not: their Unis complete on the event loop of the
     * stream's connection. Do not block in their callbacks, and hop back yourself (for example
     * with {@code emitOn}) if your code must run on its own context.
     * <p>
     * To give up a write, call {@link IrodsDataObjectStream#abandon()}, not {@code close} with
     * all flags false; see {@link IrodsDataObjectStream#close}.
     * <p>
     * Not through {@link #call}: its {@code emitOn} hop could drop the stream if the subscriber
     * cancels while the hop waits on the caller's context, and the stream would never be closed.
     * The stream open does the hop itself, inside its guarded hand-off.
     */
    public Uni<IrodsDataObjectStream> open(String logicalPath, OpenMode mode, OpenOptions opts) {
        return Uni.createFrom().deferred(() -> {
            Context caller = hopToCaller ? Vertx.currentContext() : null;
            Executor deliverOn = caller == null ? null : task -> caller.runOnContext(v -> task.run());
            requirePath(logicalPath);
            Kvp keywords = new Kvp();
            if (opts.resource() != null) {
                keywords.put(Keywords.RESC_NAME, opts.resource());
            }
            if (opts.replicaNumber() != null) {
                keywords.put(Keywords.REPL_NUM, String.valueOf(opts.replicaNumber()));
            }
            if (opts.replicaToken() != null) {
                keywords.put(Keywords.REPLICA_TOKEN, opts.replicaToken());
            }
            // Only the modes that may create the object use the default resource. With no
            // resource named they are a whole-object put (PUT_OPR): an existing object is written
            // in its existing replica, never given a second one on the default resource.
            // An open that picks its replica by number or joins one by token is neither: the
            // replica is already chosen, so no default resource and no PUT_OPR.
            boolean creates = mode == OpenMode.WRITE_TRUNCATE || mode == OpenMode.WRITE_APPEND;
            boolean picksReplica = opts.replicaNumber() != null || opts.replicaToken() != null;
            int oprType = IrodsDataObjectStream.NO_OPR_TYPE;
            if (creates && opts.resource() == null && !picksReplica) {
                putDefaultResource(keywords);
                oprType = IrodsDataObjectStream.PUT_OPR;
            }
            return IrodsDataObjectStream.open(pool.acquire(), codec.json(), logicalPath, mode, keywords.build(),
                    oprType, deliverOn);
        });
    }

    /**
     * Reads a data object as chunks of at most {@code chunkSize} bytes, over one connection. A
     * chunk is requested from the server only when the subscriber asks for one. Completes
     * without items for an empty object or range. Cancelling closes the replica and releases
     * the connection. A missing object fails with {@link IrodsNotFoundException}.
     */
    public Multi<Buffer> read(String logicalPath, ReadOptions opts) {
        return callMulti(() -> {
            requirePath(logicalPath);
            if (opts.offset() < 0) {
                throw new IllegalArgumentException("offset must not be negative: " + opts.offset());
            }
            if (opts.length() < ReadOptions.TO_END) {
                throw new IllegalArgumentException("length must be -1 (to the end) or more: " + opts.length());
            }
            Kvp keywords = new Kvp();
            if (opts.resource() != null) {
                keywords.put(Keywords.RESC_NAME, opts.resource());
            }
            if (opts.replicaNumber() != null) {
                keywords.put(Keywords.REPL_NUM, String.valueOf(opts.replicaNumber()));
            }
            Uni<IrodsDataObjectStream> opening = IrodsDataObjectStream.open(pool.acquire(), codec.json(),
                    logicalPath, OpenMode.READ, keywords.build(), null);
            return DataObjectReader.read(opening, opts.offset(), opts.length(), options.chunkSize());
        });
    }

    /**
     * Writes {@code data} to a data object over one connection, creating it or replacing its
     * content ({@code opts.append} writes after its end instead). Buffers are gathered into
     * chunks of {@code chunkSize} bytes, one write request each; the next Buffer is requested
     * only when the previous write is done. An empty {@code data} creates (or empties) the object.
     * On failure or cancellation the write's connection is dropped without closing the replica;
     * the server then marks the replica stale and unlocks it, so the object is not good but can
     * be overwritten or removed. The server unlocks the stale replica asynchronously, so an
     * immediate retry may briefly see HIERARCHY_ERROR.
     */
    public Uni<WriteResult> write(String logicalPath, Multi<Buffer> data, WriteOptions opts) {
        return call(() -> {
            requirePath(logicalPath);
            // destRescName: the resource the new object (replica) goes to.
            Kvp keywords = new Kvp();
            if (opts.resource() != null) {
                keywords.put(Keywords.DEST_RESC_NAME, opts.resource());
            } else {
                putDefaultResource(keywords);
            }
            OpenMode mode = opts.append() ? OpenMode.WRITE_APPEND : OpenMode.WRITE_TRUNCATE;
            // No resource named: a whole-object put, so an existing object is written in its
            // existing replica, never given a second one on the default resource (PUT_OPR).
            int oprType = opts.resource() == null ? IrodsDataObjectStream.PUT_OPR : IrodsDataObjectStream.NO_OPR_TYPE;
            Uni<IrodsDataObjectStream> opening = IrodsDataObjectStream.open(pool.acquire(), codec.json(),
                    logicalPath, mode, keywords.build(), oprType, null);
            return DataObjectWriter.write(opening, logicalPath, data, options.chunkSize(), opts.computeChecksum());
        });
    }

    /**
     * {@link #writeParallel(String, long, Function, int, WriteOptions)} with the configured default
     * stream count ({@link IrodsClientOptions#parallelStreams()}), checked against the same cap.
     */
    public Uni<WriteResult> writeParallel(String logicalPath, long size, Function<Range, Multi<Buffer>> source,
            WriteOptions opts) {
        return writeParallel(logicalPath, size, source, options.parallelStreams(), opts);
    }

    /**
     * Writes a data object of {@code size} bytes over up to {@code streams} connections at once,
     * creating it or replacing its content. The bytes are cut into contiguous ranges, one per
     * stream (the last takes the remainder), and {@code source} is asked once for each range's
     * bytes; it must emit exactly the range's length. {@link
     * org.sitenetsoft.quarkus.irods.client.io.FileRangeSource} serves ranges of a local file.
     * Fewer streams are used when ranges would otherwise be empty; {@code size == 0} creates an
     * empty object without asking {@code source}.
     * <p>
     * An explicit opt-in: a one-shot {@code Multi} cannot be split into ranges, so {@link #write}
     * never goes parallel on its own. {@code streams} must be between 1 and {@code pool.maxSize - 1}
     * (one connection stays free for other work), otherwise the Uni fails with
     * {@link IllegalArgumentException} before any I/O. {@code opts.append} is not supported.
     * <p>
     * If any range fails, the whole write fails with that error; every open stream's connection
     * is dropped without a close, so the server marks the replica stale (not good) and unlocks
     * it, and all connections are released. The server unlocks the stale replica asynchronously,
     * so an immediate retry may briefly see HIERARCHY_ERROR.
     * See {@link ParallelWriter} for the protocol.
     */
    public Uni<WriteResult> writeParallel(String logicalPath, long size, Function<Range, Multi<Buffer>> source,
            int streams, WriteOptions opts) {
        return call(() -> {
            requirePath(logicalPath);
            int cap = options.pool().maxSize() - 1;
            if (streams < 1 || streams > cap) {
                throw new IllegalArgumentException("parallelStreams must be at least 1 and at most pool.maxSize - 1 = "
                        + cap + ", was " + streams);
            }
            if (size < 0) {
                throw new IllegalArgumentException("size must not be negative: " + size);
            }
            if (source == null) {
                throw new IllegalArgumentException("source must not be null");
            }
            if (opts.append()) {
                throw new IllegalArgumentException("append is not supported by writeParallel");
            }
            return ParallelWriter.write(pool, codec.json(), logicalPath, size, source, streams, options.chunkSize(),
                    opts.resource(), options.defaultResource(), opts.computeChecksum());
        });
    }

    /**
     * Adds the configured default resource ({@link IrodsClientOptions#defaultResource()}), if any,
     * as the defRescName keyword. Only for calls that name no resource themselves.
     */
    private void putDefaultResource(Kvp keywords) {
        if (options.defaultResource() != null) {
            keywords.put(Keywords.DEF_RESC_NAME, options.defaultResource());
        }
    }

    // ---- Collections --------------------------------------------------------------------------

    /** Creates a collection (rcCollCreate); {@code recursive} also creates missing parents, like imkdir -p. */
    public Uni<Void> createCollection(String path, boolean recursive) {
        return call(() -> {
            requirePath(path);
            CollInpNew_PI input = new CollInpNew_PI();
            input.collName = path;
            input.KeyValPair_PI = new Kvp().flagIf(recursive, Keywords.RECURSIVE_OPR).build();
            return pool.withConnection(conn -> conn.request(ApiNumbers.COLL_CREATE, input, Buffer.buffer()))
                    .replaceWithVoid();
        });
    }

    /**
     * Removes a collection (rcRmColl). Without {@code recursive} the collection must be empty.
     * A forced recursive remove makes the server send a progress report after every 10 data
     * objects it deletes and wait for an acknowledgement; the connection answers those (see
     * {@link IrodsConnection#requestWithCollectionProgress}), and the Uni completes only when the
     * whole collection is gone.
     */
    public Uni<Void> removeCollection(String path, RemoveOptions opts) {
        return call(() -> {
            requirePath(path);
            CollInpNew_PI input = new CollInpNew_PI();
            input.collName = path;
            input.KeyValPair_PI = new Kvp()
                    .flagIf(opts.force(), Keywords.FORCE_FLAG)
                    .flagIf(opts.recursive(), Keywords.RECURSIVE_OPR)
                    .build();
            return pool.withConnection(
                    conn -> conn.requestWithCollectionProgress(ApiNumbers.RM_COLL, input, Buffer.buffer()))
                    .replaceWithVoid();
        });
    }

    /**
     * Lists the entries of a collection: sub-collections first, then data objects, each group in
     * path order. {@code opts.recursive} descends into every sub-collection. A data object with
     * several replicas is one entry. The collection itself is not listed. A path that does not exist
     * fails with {@link IrodsNotFoundException}; a data object path fails with {@link
     * IrodsException} NOT_A_COLLECTION; an existing empty collection lists as empty. Paths are matched literally ({@code '}, {@code %}, {@code _},
     * spaces and non-ASCII are ordinary characters); see {@link Listing}. Pages of {@code
     * opts.pageSize} rows are read as the subscriber asks for items.
     */
    public Multi<IrodsEntry> list(String collection, ListOptions opts) {
        return callMulti(() -> {
            requirePath(collection);
            return Listing.list(query -> runQuery(query, null), () -> typeOf(collection), collection, opts);
        });
    }

    // ---- Metadata (AVU) -------------------------------------------------------------------------
    // Request layouts adapted from irods4j IRODSMetadata.java (BSD-3-Clause)

    /** Number of AVUs read per GenQuery2 page by {@link #metadata}. */
    private static final int METADATA_PAGE_SIZE = 100;

    /** Adds one AVU to the entity (rcModAVUMetadata, like {@code imeta add}). Adding an AVU the entity already has fails. */
    public Uni<Void> addMetadata(IrodsEntity target, Avu avu) {
        return modAvu("add", target, avu);
    }

    /** Removes one exact AVU (attribute, value and unit all match; like {@code imeta rm}). A missing AVU fails. */
    public Uni<Void> removeMetadata(IrodsEntity target, Avu avu) {
        return modAvu("rm", target, avu);
    }

    /**
     * Sets an attribute like {@code imeta set}: <b>every existing value of that attribute name
     * is replaced</b> by the given AVU (value and unit); an attribute the entity does not have
     * yet is simply added. Other attributes are not touched.
     */
    public Uni<Void> setMetadata(IrodsEntity target, Avu avu) {
        return modAvu("set", target, avu);
    }

    /** One rcModAVUMetadata request: arg0 is the action, arg1 the entity flag (-d, -C, -R, -u). */
    private Uni<Void> modAvu(String action, IrodsEntity target, Avu avu) {
        return call(() -> {
            requireTarget(target);
            requireValid(avu);
            ModAVUMetadataInp_PI input = new ModAVUMetadataInp_PI();
            input.arg0 = action;
            input.arg1 = target.modAvuFlag();
            input.arg2 = target.name();
            input.arg3 = avu.attribute();
            input.arg4 = avu.value();
            input.arg5 = avu.unit() == null ? "" : avu.unit();
            // arg6 to arg9 stay null: the codec sends them as empty strings. No keywords.
            input.KeyValPair_PI = new Kvp().build();
            return pool.withConnection(conn -> conn.request(ApiNumbers.MOD_AVU_METADATA, input, Buffer.buffer()))
                    .replaceWithVoid();
        });
    }

    /**
     * Applies several add/remove operations to one entity in one request
     * (rc_atomic_apply_metadata_operations, API 20002). The server runs them in one database
     * transaction, in order: if any operation fails, none of them takes effect and the call fails.
     * The JSON request is {@code {"admin_mode":false,"entity_name":..,"entity_type":..,
     * "operations":[{"operation":"add"|"remove","attribute":..,"value":..,"units":..}]}}.
     */
    public Uni<Void> atomicMetadata(IrodsEntity target, List<AvuOperation> ops) {
        return call(() -> {
            requireTarget(target);
            if (ops == null || ops.isEmpty()) {
                throw new IllegalArgumentException("ops must not be null or empty");
            }
            List<Map<String, Object>> operations = new ArrayList<>();
            for (AvuOperation op : ops) {
                requireValid(op.avu());
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("operation", op.op().wire());
                m.put("attribute", op.avu().attribute());
                m.put("value", op.avu().value());
                m.put("units", op.avu().unit() == null ? "" : op.avu().unit());
                operations.add(m);
            }
            Map<String, Object> json = new LinkedHashMap<>();
            json.put("admin_mode", false);
            json.put("entity_name", target.name());
            json.put("entity_type", target.atomicType());
            json.put("operations", operations);
            return atomicRequest(ApiNumbers.ATOMIC_APPLY_METADATA_OPERATIONS, json);
        });
    }

    /**
     * Streams the AVUs of an entity ordered by attribute, value, unit. A missing unit reads as
     * the empty string. Pages of {@value #METADATA_PAGE_SIZE} rows are read as the subscriber
     * asks. An entity that does not exist fails with {@link IrodsNotFoundException}; one that
     * exists without metadata is an empty stream. Names are matched literally.
     */
    public Multi<Avu> metadata(IrodsEntity target) {
        return callMulti(() -> {
            requireTarget(target);
            String query = metadataQuery(target);
            return Multi.createFrom().deferred(() -> {
                AtomicBoolean any = new AtomicBoolean();
                AtomicReference<Avu> previous = new AtomicReference<>();
                return GenQuery2.stream(q -> runQuery(q, null), query, METADATA_PAGE_SIZE)
                        // The catalog query is an outer join: an entity without metadata still
                        // returns one row with an empty (or null) attribute. That is no AVU.
                        .filter(row -> row.get(0) != null && !row.get(0).isEmpty())
                        .map(row -> new Avu(row.get(0), row.get(1) == null ? "" : row.get(1), row.get(2) == null ? "" : row.get(2)))
                        // A data object is joined with its replicas, so each AVU comes once per
                        // replica; rows are sorted, so the copies are neighbours.
                        .filter(avu -> !avu.equals(previous.getAndSet(avu)))
                        .invoke(avu -> any.set(true))
                        // An empty result does not tell a missing entity from one without
                        // metadata, so only then ask whether the entity exists.
                        .onCompletion().switchTo(() -> any.get() ? Multi.createFrom().<Avu>empty()
                                : requireExists(target).onItem().<Avu>transformToMulti(v -> Multi.createFrom().empty()));
            });
        });
    }

    private static String metadataQuery(IrodsEntity target) {
        return switch (target) {
            case IrodsEntity.DataObject d -> {
                int slash = d.path().lastIndexOf('/');
                String coll = slash <= 0 ? "/" : d.path().substring(0, slash);
                yield "select META_DATA_ATTR_NAME, META_DATA_ATTR_VALUE, META_DATA_ATTR_UNITS where COLL_NAME = "
                        + GenQuery2.literal(coll) + " and DATA_NAME = " + GenQuery2.literal(d.path().substring(slash + 1))
                        + " order by META_DATA_ATTR_NAME, META_DATA_ATTR_VALUE, META_DATA_ATTR_UNITS";
            }
            case IrodsEntity.Collection c -> "select META_COLL_ATTR_NAME, META_COLL_ATTR_VALUE, META_COLL_ATTR_UNITS where COLL_NAME = "
                    + GenQuery2.literal(GenQuery2.trimTrailingSlashes(c.path()))
                    + " order by META_COLL_ATTR_NAME, META_COLL_ATTR_VALUE, META_COLL_ATTR_UNITS";
            case IrodsEntity.Resource r -> "select META_RESC_ATTR_NAME, META_RESC_ATTR_VALUE, META_RESC_ATTR_UNITS where RESC_NAME = "
                    + GenQuery2.literal(r.name())
                    + " order by META_RESC_ATTR_NAME, META_RESC_ATTR_VALUE, META_RESC_ATTR_UNITS";
            case IrodsEntity.User u -> "select META_USER_ATTR_NAME, META_USER_ATTR_VALUE, META_USER_ATTR_UNITS where USER_NAME = "
                    + GenQuery2.literal(u.name())
                    + " order by META_USER_ATTR_NAME, META_USER_ATTR_VALUE, META_USER_ATTR_UNITS";
        };
    }

    /** Completes if the entity exists, fails with {@link IrodsNotFoundException} if not. */
    private Uni<Void> requireExists(IrodsEntity target) {
        Uni<Boolean> found = switch (target) {
            case IrodsEntity.DataObject d -> typeOf(d.path()).map(t -> t == IrodsObjectType.DATA_OBJECT)
                    .onFailure(IrodsNotFoundException.class).recoverWithItem(false);
            case IrodsEntity.Collection c -> typeOf(c.path()).map(t -> t == IrodsObjectType.COLLECTION)
                    .onFailure(IrodsNotFoundException.class).recoverWithItem(false);
            case IrodsEntity.Resource r -> runQuery("select RESC_NAME where RESC_NAME = " + GenQuery2.literal(r.name()), null)
                    .map(rows -> !rows.isEmpty());
            case IrodsEntity.User u -> runQuery("select USER_NAME where USER_NAME = " + GenQuery2.literal(u.name()), null)
                    .map(rows -> !rows.isEmpty());
        };
        return found.onItem().transformToUni(yes -> yes
                ? Uni.createFrom().<Void>nullItem()
                : Uni.createFrom().<Void>failure(new IrodsNotFoundException(IRODSErrorCodes.CAT_NO_ROWS_FOUND,
                        "CAT_NO_ROWS_FOUND", "No such " + target.atomicType() + ": " + target.name(), List.of())));
    }

    /** Write-side check: attribute and value must not be blank (the unit may be null). */
    private static void requireValid(Avu avu) {
        if (avu == null) {
            throw new IllegalArgumentException("avu must not be null");
        }
        if (avu.attribute() == null || avu.attribute().isBlank()) {
            throw new IllegalArgumentException("AVU attribute must not be null or blank");
        }
        if (avu.value() == null || avu.value().isBlank()) {
            throw new IllegalArgumentException("AVU value must not be null or blank");
        }
    }

    private static void requireTarget(IrodsEntity target) {
        if (target == null) {
            throw new IllegalArgumentException("target must not be null");
        }
        if (target instanceof IrodsEntity.DataObject || target instanceof IrodsEntity.Collection) {
            requirePath(target.name());
        }
    }

    /** Sends a JSON document in a BinBytesBuf_PI to an atomic API and discards the reply. */
    private Uni<Void> atomicRequest(int apiNumber, Map<String, Object> json) {
        BinBytesBuf_PI input = new BinBytesBuf_PI();
        try {
            input.buf = codec.json().writeValueAsString(json);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException("Cannot build the request", e);
        }
        input.buflen = input.buf.getBytes(StandardCharsets.UTF_8).length;
        return pool.withConnection(conn -> conn.request(apiNumber, input, Buffer.buffer())).replaceWithVoid();
    }

    // ---- ACLs -----------------------------------------------------------------------------------

    /**
     * Sets the permission of a user or group on a collection or data object (rcModAccessControl,
     * like {@code ichmod}); {@link Permission#NULL} removes it. {@code zone} may be null: then
     * the zone in {@code user} ({@code name#zone}) is used, or else the client's configured zone
     * ({@code options().zone()}). Giving both a zone and a {@code #} in the user is refused. {@code recursive} applies
     * to everything below a collection as well.
     */
    public Uni<Void> setPermission(String path, String user, String zone, Permission p, boolean recursive) {
        return call(() -> {
            requirePath(path);
            if (user == null || user.isBlank()) {
                throw new IllegalArgumentException("user must not be null or blank");
            }
            if (p == null) {
                throw new IllegalArgumentException("permission must not be null");
            }
            int hash = user.indexOf('#');
            if (zone != null && hash >= 0) {
                throw new IllegalArgumentException("give the zone either as the zone argument or as name#zone, not both");
            }
            String name = user;
            // No zone given: the client's own zone.
            String userZone = zone == null ? options.zone() : zone;
            if (hash > 0) {
                name = user.substring(0, hash);
                userZone = user.substring(hash + 1);
            }
            ModAccessControlInp_PI input = new ModAccessControlInp_PI();
            input.recursiveFlag = recursive ? 1 : 0;
            input.accessLevel = p.wire();
            input.userName = name;
            input.zone = userZone;
            input.path = path;
            return pool.withConnection(conn -> conn.request(ApiNumbers.MOD_ACCESS_CONTROL, input, Buffer.buffer()))
                    .replaceWithVoid();
        });
    }

    /**
     * Applies several ACL changes to one path in one request (rc_atomic_apply_acl_operations,
     * API 20005); the server applies them in one transaction, so a failure leaves the ACL
     * unchanged. JSON request: {@code {"logical_path":..,"admin_mode":false,"operations":
     * [{"entity_name":..,"acl":"read"|"write"|"own"|"null"}]}}.
     */
    public Uni<Void> atomicAcl(String path, List<AclOperation> ops) {
        return call(() -> {
            requirePath(path);
            if (ops == null || ops.isEmpty()) {
                throw new IllegalArgumentException("ops must not be null or empty");
            }
            List<Map<String, Object>> operations = new ArrayList<>();
            for (AclOperation op : ops) {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("entity_name", op.entityName());
                m.put("acl", op.permission().wire());
                operations.add(m);
            }
            Map<String, Object> json = new LinkedHashMap<>();
            json.put("logical_path", path);
            json.put("admin_mode", false);
            json.put("operations", operations);
            return atomicRequest(ApiNumbers.ATOMIC_APPLY_ACL_OPERATIONS, json);
        });
    }

    // ---- Queries ------------------------------------------------------------------------------

    /**
     * Runs a GenQuery2 query (rcGenQuery2, API 10221) and returns its rows. No rows is an empty
     * result, not an error. Values are strings, in select-list order. At most {@value
     * GenQuery2#MAX_QUERY_ROWS} rows: the client adds a LIMIT of one more to a query that has no
     * paging clause (the server would otherwise cut at 256 rows without saying so) and fails with
     * an {@link IrodsException} if more come back; use {@link #queryStream} for big results. A
     * query with its own LIMIT or OFFSET runs as written. Build conditions with {@link
     * GenQuery2#literal} when they hold data you did not write yourself.
     */
    public Uni<GenQuery2Result> query(String genquery2, QueryOptions opts) {
        return call(() -> {
            if (genquery2 == null || genquery2.isBlank()) {
                throw new IllegalArgumentException("query must not be blank");
            }
            return GenQuery2.executeBounded(q -> runQuery(q, opts.zone()), genquery2, GenQuery2.MAX_QUERY_ROWS)
                    .map(GenQuery2Result::new);
        });
    }

    /**
     * Streams every row of a GenQuery2 query, {@code opts.pageSize} rows per request ({@code
     * LIMIT n OFFSET k} is appended; a short page ends the stream). A page is requested only
     * when the subscriber asks for a row beyond the previous one, and each page uses its own
     * pooled connection. Give the query an ORDER BY so the pages line up. A query that already
     * holds LIMIT or OFFSET fails with {@link IllegalArgumentException}.
     */
    public Multi<List<String>> queryStream(String genquery2, QueryOptions opts) {
        return callMulti(() -> GenQuery2.stream(query -> runQuery(query, opts.zone()), genquery2, opts.pageSize()));
    }

    /**
     * Runs a pre-defined specific query (rcSpecificQuery, API 722) by its alias, for example
     * "ls", which lists the aliases. {@code args} fill its bind variables, at most 10. No rows
     * is an empty result. Unknown aliases fail with CAT_UNKNOWN_SPECIFIC_QUERY. All pages the
     * server offers are read and returned together.
     */
    public Uni<SpecificQueryResult> specificQuery(String alias, List<String> args) {
        return call(() -> {
            if (alias == null || alias.isBlank()) {
                throw new IllegalArgumentException("alias must not be blank");
            }
            List<String> bind = args == null ? List.of() : args;
            if (bind.size() > 10) {
                throw new IllegalArgumentException("A specific query takes at most 10 arguments, got " + bind.size());
            }
            // Adapted from irods4j IRODSQuery.executeSpecificQueryImpl (BSD-3-Clause).
            SpecificQueryInp_PI input = new SpecificQueryInp_PI();
            input.sql = alias;
            input.maxRows = SPECIFIC_QUERY_PAGE_ROWS;
            input.KeyValPair_PI = new Kvp().build();
            String[] slots = new String[10];
            for (int i = 0; i < bind.size(); i++) {
                slots[i] = bind.get(i);
            }
            input.arg1 = slots[0];
            input.arg2 = slots[1];
            input.arg3 = slots[2];
            input.arg4 = slots[3];
            input.arg5 = slots[4];
            input.arg6 = slots[5];
            input.arg7 = slots[6];
            input.arg8 = slots[7];
            input.arg9 = slots[8];
            input.arg10 = slots[9];
            return pool.withConnection(conn -> specificPages(conn, input, new ArrayList<>()))
                    .map(SpecificQueryResult::new);
        });
    }

    /** One GenQuery2 query on a pooled connection; the connection is released as soon as it answers. */
    private Uni<List<List<String>>> runQuery(String query, String zone) {
        return pool.withConnection(conn -> GenQuery2.execute(conn, query, zone));
    }

    /**
     * Reads a specific query's pages into {@code rows}. The reply is column-major (one
     * SqlResult_PI per column, each holding a value per row); {@code continueInx} above zero
     * means more pages follow and goes back into the next request. "No rows" ends the loop.
     */
    private Uni<List<List<String>>> specificPages(IrodsConnection conn, SpecificQueryInp_PI input,
            List<List<String>> rows) {
        return conn.request(ApiNumbers.SPECIFIC_QUERY, input, Buffer.buffer())
                .flatMap(reply -> {
                    GenQueryOut_PI out = reply.body(GenQueryOut_PI.class);
                    for (int r = 0; r < out.rowCnt; r++) {
                        List<String> row = new ArrayList<>(out.attriCnt);
                        for (int c = 0; c < out.attriCnt; c++) {
                            SqlResult_PI column = out.SqlResult_PI.get(c);
                            row.add(column.value.get(r));
                        }
                        rows.add(row);
                    }
                    if (out.continueInx > 0) {
                        input.continueInx = out.continueInx;
                        return specificPages(conn, input, rows);
                    }
                    return Uni.createFrom().item(rows);
                })
                .onFailure(e -> e instanceof IrodsException ie && "CAT_NO_ROWS_FOUND".equals(ie.codeName()))
                .recoverWithItem(rows);
    }

    // ---- Rules --------------------------------------------------------------------------------

    /**
     * Runs rule-language code on the server (rcExecMyRule, API 625) and returns the requested
     * output variables plus what the rule wrote to stdout and stderr.
     * <p>
     * <b>Security:</b> {@code ruleText} is executed as code, with the privileges of the
     * authenticated user, and is not sanitised. Never build it from untrusted input. Pass data
     * through {@code inputs} instead: values travel as separate string parameters and are never
     * part of the rule text. The text is wrapped as {@code @external rule { <ruleText> }}, so an
     * unbalanced closing brace in it ends the rule body early, and a trailing {@code #}
     * comment swallows the wrapper's closing brace.
     * <p>
     * {@code inputs} maps rule variable names to values; {@code outputs} lists the variables to
     * read back after the rule ran. Every name must be {@code *name} (a star, then letters,
     * digits or underscore), otherwise {@link IllegalArgumentException}. Either may be null for
     * none. A requested output the server does not return fails with {@link IrodsException}
     * (no partial result); only string (STR_PI) outputs are supported; an output returned but not requested is ignored. A failing rule
     * (for example {@code fail(-1000)}) fails with an {@link IrodsException} carrying the
     * server's negative code.
     * <p>
     * Client-side microservices are not supported: a rule that calls {@code msiDataObjPut} or
     * {@code msiDataObjGet} makes the server ask the client to transfer a local file. That call
     * fails with {@link IrodsConnectionException} and its connection is dropped (never reused).
     */
    public Uni<RuleResult> executeRule(String ruleText, Map<String, String> inputs, List<String> outputs,
            RuleOptions opts) {
        return call(() -> {
            if (ruleText == null || ruleText.isBlank()) {
                throw new IllegalArgumentException("ruleText must not be blank");
            }
            Map<String, String> in = inputs == null ? Map.of() : inputs;
            List<String> out = outputs == null ? List.of() : outputs;
            for (String name : in.keySet()) {
                requireRuleVariable(name);
            }
            for (String name : out) {
                requireRuleVariable(name);
            }
            for (String value : in.values()) {
                if (value == null) {
                    throw new IllegalArgumentException("rule input values must not be null");
                }
            }
            RuleOptions options = opts == null ? RuleOptions.defaults() : opts;

            // Adapted from irods4j IRODSRules.executeRule (BSD-3-Clause).
            ExecMyRuleInp_PI input = new ExecMyRuleInp_PI();
            input.RHostAddr_PI = new RHostAddr_PI(); // unused by the server but required on the wire
            // The rule language needs the "@external rule { ... }" wrapper to treat the text as a rule body.
            input.myRule = "@external rule { " + ruleText + " }";
            input.KeyValPair_PI = new Kvp().put(Keywords.INSTANCE_NAME, options.ruleEngineInstance()).build();
            // Output variables to return, "%"-separated; "ruleExecOut" asks for stdout and stderr.
            List<String> wanted = new ArrayList<>(new LinkedHashSet<>(out));
            List<String> descriptor = new ArrayList<>(wanted);
            descriptor.add(RULE_EXEC_OUT);
            input.outParamDesc = String.join("%", descriptor);
            // Inputs are STR_PI parameters, so a value can never become rule text.
            input.MsParamArray_PI = new MsParamArray_PI();
            input.MsParamArray_PI.MsParam_PI = new ArrayList<>();
            for (Map.Entry<String, String> e : in.entrySet()) {
                MsParam_PI param = new MsParam_PI();
                param.label = e.getKey();
                param.type = "STR_PI";
                STR_PI str = new STR_PI();
                str.myStr = e.getValue();
                param.inOutStruct = str;
                input.MsParamArray_PI.MsParam_PI.add(param);
            }
            input.MsParamArray_PI.paramLen = input.MsParamArray_PI.MsParam_PI.size();

            return pool.withConnection(conn -> conn.request(ApiNumbers.EXEC_MY_RULE, input, Buffer.buffer()))
                    .map(reply -> ruleResult(reply.body(MsParamArray_PI.class), wanted));
        });
    }

    /** Picks the requested outputs and the stdout/stderr buffers out of a rule's reply parameters. */
    private static RuleResult ruleResult(MsParamArray_PI reply, List<String> wanted) {
        Map<String, String> values = new LinkedHashMap<>();
        String stdout = "";
        String stderr = "";
        if (reply.MsParam_PI != null) {
            for (MsParam_PI param : reply.MsParam_PI) {
                if (param.inOutStruct instanceof STR_PI str) {
                    if (wanted.contains(param.label)) {
                        values.put(param.label, str.myStr == null ? "" : str.myStr);
                    }
                } else if (param.inOutStruct instanceof ExecCmdOut_PI cmdOut && cmdOut.BinBytesBuf_PI != null) {
                    // Buffer 0 is stdout, buffer 1 is stderr.
                    stdout = ruleBuffer(cmdOut.BinBytesBuf_PI, 0);
                    stderr = ruleBuffer(cmdOut.BinBytesBuf_PI, 1);
                }
            }
        }
        for (String name : wanted) {
            if (!values.containsKey(name)) {
                // Fail closed: do not hand back a partial map.
                throw new IrodsException(IRODSErrorCodes.SYS_INTERNAL_ERR, "SYS_INTERNAL_ERR",
                        "The server did not return the requested rule output " + name, List.of());
            }
        }
        Map<String, String> ordered = new LinkedHashMap<>();
        for (String name : wanted) {
            ordered.put(name, values.get(name));
        }
        return new RuleResult(ordered, stdout, stderr);
    }

    /** A stdout/stderr buffer as text. irods4j already decoded it from base64 as UTF-8; the server pads with NULs. */
    private static String ruleBuffer(List<BinBytesBuf_PI> buffers, int index) {
        if (index >= buffers.size() || buffers.get(index) == null || buffers.get(index).buf == null) {
            return "";
        }
        String text = buffers.get(index).buf;
        int end = text.length();
        while (end > 0 && text.charAt(end - 1) == '\0') {
            end--;
        }
        return text.substring(0, end);
    }

    private static void requireRuleVariable(String name) {
        if (name == null || !RULE_VARIABLE.matcher(name).matches()) {
            throw new IllegalArgumentException(
                    "Rule variable names must look like *name (letters, digits, underscore), got: " + name);
        }
    }

    // ---- Escape hatch, state, lifecycle ---------------------------------------------------------

    /** Runs {@code fn} with one pooled connection, released when the returned Uni terminates. */
    public <T> Uni<T> withConnection(Function<IrodsConnection, Uni<T>> fn) {
        return call(() -> pool.withConnection(fn));
    }

    public IrodsClientOptions options() {
        return options;
    }

    public PoolStats poolStats() {
        return pool.stats();
    }

    /** Info of the connection that most recently completed login, or null if none has yet. */
    public ConnectionInfo serverInfo() {
        return origin.serverInfo;
    }

    /** Closes the pool (idle connections are disconnected) and then the shared network client. */
    public Uni<Void> closeAsync() {
        return call(() -> pool.close().onTermination().call(connector::close));
    }

    /**
     * Blocking close. Refuses to run on an event-loop thread, where waiting would stall the loop
     * the close itself needs; use {@link #closeAsync()} there.
     */
    @Override
    public void close() {
        if (Context.isOnEventLoopThread()) {
            throw new IllegalStateException("close() blocks; call closeAsync() on an event-loop thread");
        }
        closeAsync().await().indefinitely();
    }

    // ---- Helpers ------------------------------------------------------------------------------

    /**
     * The one place that puts results back on the caller's context. At subscription time, if the
     * subscriber is on a Vert.x context, the result (item or failure) is re-emitted on that
     * context; the pool itself completes on its own event loop. From a plain thread nothing changes.
     * The supplier runs at subscription, so argument checks it throws become failures of the Uni.
     */
    private <T> Uni<T> call(Supplier<Uni<T>> operation) {
        return Uni.createFrom().deferred(() -> {
            Context caller = hopToCaller ? Vertx.currentContext() : null;
            Uni<T> uni = operation.get();
            return caller == null ? uni : uni.emitOn(task -> caller.runOnContext(v -> task.run()));
        });
    }

    /**
     * {@link #call} for a Multi: items, the failure and the completion are re-emitted on the
     * caller's Vert.x context, if there is one. Unlike {@code Multi.emitOn}, which asks its
     * upstream for a batch of items in advance, this moves one item at a time and asks upstream
     * for the next only when the subscriber does ({@code transformToUniAndConcatenate} does not
     * prefetch), so the backpressure of {@link #read} reaches the server unchanged.
     */
    private <T> Multi<T> callMulti(Supplier<Multi<T>> operation) {
        return Multi.createFrom().deferred(() -> {
            Context caller = hopToCaller ? Vertx.currentContext() : null;
            Multi<T> multi = operation.get();
            if (caller == null) {
                return multi;
            }
            Executor onCaller = task -> caller.runOnContext(v -> task.run());
            return multi
                    .onItem().transformToUniAndConcatenate(item -> Uni.createFrom().item(item).emitOn(onCaller))
                    .onFailure().recoverWithMulti(failure -> Uni.createFrom().<T>failure(failure)
                            .emitOn(onCaller).toMulti())
                    .onCompletion().call(() -> Uni.createFrom().voidItem().emitOn(onCaller));
        });
    }

    private static void requirePath(String logicalPath) {
        if (logicalPath == null || logicalPath.isBlank()) {
            throw new IllegalArgumentException("logical path must not be null or blank");
        }
        if (!logicalPath.startsWith("/")) {
            throw new IllegalArgumentException("logical path must be absolute (start with '/'): " + logicalPath);
        }
    }

    /** The two-part request of rename and copy: source path and keywords, then destination path and keywords. */
    private static DataObjCopyInp_PI twoPaths(String from, Kvp fromKeywords, String to, Kvp toKeywords) {
        DataObjCopyInp_PI input = new DataObjCopyInp_PI();
        input.DataObjInp_PI = new DataObjInp_PI[] { new DataObjInp_PI(), new DataObjInp_PI() };
        input.DataObjInp_PI[0].objPath = from;
        input.DataObjInp_PI[0].KeyValPair_PI = fromKeywords.build();
        input.DataObjInp_PI[1].objPath = to;
        input.DataObjInp_PI[1].KeyValPair_PI = toKeywords.build();
        return input;
    }

    private Uni<IrodsDataObjectStat> statOn(IrodsConnection conn, String logicalPath) {
        DataObjInp_PI input = new DataObjInp_PI();
        input.objPath = logicalPath;
        input.KeyValPair_PI = new Kvp().build();
        return conn.request(ApiNumbers.OBJ_STAT, input, Buffer.buffer()).map(reply -> {
            RodsObjStat_PI s = reply.body(RodsObjStat_PI.class);
            // Times are seconds since the epoch, sent as decimal strings.
            return new IrodsDataObjectStat(
                    logicalPath,
                    switch (s.objType) {
                        case DATA_OBJ_T -> IrodsObjectType.DATA_OBJECT;
                        case COLL_OBJ_T -> IrodsObjectType.COLLECTION;
                        default -> IrodsObjectType.OTHER;
                    },
                    s.objSize,
                    s.ownerName,
                    s.ownerZone,
                    Instant.ofEpochSecond(Long.parseLong(s.createTime)),
                    Instant.ofEpochSecond(Long.parseLong(s.modifyTime)),
                    s.chksum == null || s.chksum.isEmpty() ? null : s.chksum);
        });
    }
}
