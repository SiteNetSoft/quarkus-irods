package org.sitenetsoft.quarkus.irods.client;

import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Stream;

import org.sitenetsoft.quarkus.irods.client.connection.ConnectionInfo;
import org.sitenetsoft.quarkus.irods.client.internal.InputStreamPublisher;
import org.sitenetsoft.quarkus.irods.client.internal.MultiInputStream;
import org.sitenetsoft.quarkus.irods.client.model.AclOperation;
import org.sitenetsoft.quarkus.irods.client.model.Avu;
import org.sitenetsoft.quarkus.irods.client.model.AvuOperation;
import org.sitenetsoft.quarkus.irods.client.model.ChecksumOptions;
import org.sitenetsoft.quarkus.irods.client.model.CopyOptions;
import org.sitenetsoft.quarkus.irods.client.model.GenQuery2Result;
import org.sitenetsoft.quarkus.irods.client.model.IrodsDataObjectStat;
import org.sitenetsoft.quarkus.irods.client.model.IrodsEntity;
import org.sitenetsoft.quarkus.irods.client.model.IrodsEntry;
import org.sitenetsoft.quarkus.irods.client.model.IrodsObjectType;
import org.sitenetsoft.quarkus.irods.client.model.ListOptions;
import org.sitenetsoft.quarkus.irods.client.model.Permission;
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
import org.sitenetsoft.quarkus.irods.client.pool.PoolStats;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.subscription.Cancellable;
import io.vertx.core.Context;
import io.vertx.core.buffer.Buffer;

/**
 * Blocking view of an {@link IrodsClient}: every {@code Uni} method becomes a plain return
 * (waiting with {@code await().indefinitely()}), and the streaming methods become
 * {@link InputStream} / {@link Stream}.
 * <p>
 * <b>How long a call can block.</b> The pool's acquire timeout bounds only the wait for a free
 * connection, and the connect timeout bounds opening and logging in a new one. Once a request is
 * on the wire nothing here limits the wait for the server's answer: a hung agent or catalog
 * blocks the calling thread until the server answers or the socket fails. If you need a limit,
 * use the async client ({@link #asyncClient()}) with {@code ifNoItem().after(...)}. A call cut
 * short that way drops its connection instead of returning it to the pool, so the next caller
 * never waits behind the unanswered request.
 * <p>
 * Must be called from a thread that may block: a plain thread, a Quarkus {@code @Blocking}
 * method, or a Vert.x worker or virtual-thread verticle (results are not re-delivered on the caller's
 * context, so waiting there cannot deadlock). On a Vert.x event-loop thread every method throws {@link IllegalStateException}
 * before doing any I/O; use {@link IrodsClient} there.
 * <p>
 * Not mirrored: {@code withConnection} (use the async client) and {@code open} (the low-level
 * stream of seek/read/write calls has no cheap blocking form worth its own wrapper; use
 * {@link #read} and {@link #write}, or {@code IrodsClient.open} on a worker thread through
 * {@link #asyncClient()}).
 * <p>
 * {@link #list}, {@link #queryStream} and {@link #metadata} return streams that read their rows
 * page by page; each page takes a pooled connection for its one request and releases it, so a
 * stream holds a connection only while a page is being fetched, not between pages. Close them
 * (try-with-resources) if you stop early, which cancels the underlying {@code Multi}.
 */
public final class BlockingIrodsClient implements AutoCloseable {

    private final IrodsClient original;
    // Same pool, but results are not hopped back to the caller's Vert.x context: the caller is
    // blocked waiting for them, which on a worker/virtual-thread context would be a deadlock.
    private final IrodsClient delegate;

    public BlockingIrodsClient(IrodsClient delegate) {
        this.original = delegate;
        this.delegate = delegate.withoutCallerHop();
    }

    /** The async client behind this one, for the calls that are not mirrored. */
    public IrodsClient asyncClient() {
        return original;
    }

    /** Refuses to block a Vert.x event-loop thread. Called first in every blocking method. */
    private static void requireWorkerThread() {
        if (Context.isOnEventLoopThread()) {
            throw new IllegalStateException(
                    "BlockingIrodsClient must not be called on a Vert.x event-loop thread; use IrodsClient");
        }
    }

    /** Waits for the result of {@code uni}; the failure is rethrown as the original exception. */
    private static <T> T block(Uni<T> uni) {
        return uni.await().indefinitely();
    }

    // ---- Data objects and collections ---------------------------------------------------------

    public IrodsDataObjectStat stat(String logicalPath) {
        requireWorkerThread();
        return block(delegate.stat(logicalPath));
    }

    public boolean exists(String logicalPath) {
        requireWorkerThread();
        return block(delegate.exists(logicalPath));
    }

    public IrodsObjectType typeOf(String logicalPath) {
        requireWorkerThread();
        return block(delegate.typeOf(logicalPath));
    }

    public void remove(String logicalPath, RemoveOptions opts) {
        requireWorkerThread();
        block(delegate.remove(logicalPath, opts));
    }

    public void rename(String from, String to) {
        requireWorkerThread();
        block(delegate.rename(from, to));
    }

    public void copy(String from, String to, CopyOptions opts) {
        requireWorkerThread();
        block(delegate.copy(from, to, opts));
    }

    public String checksum(String logicalPath, ChecksumOptions opts) {
        requireWorkerThread();
        return block(delegate.checksum(logicalPath, opts));
    }

    public void replicate(String logicalPath, String resource) {
        requireWorkerThread();
        block(delegate.replicate(logicalPath, resource));
    }

    public void touch(String logicalPath, TouchOptions opts) {
        requireWorkerThread();
        block(delegate.touch(logicalPath, opts));
    }

    /**
     * Reads a data object as a blocking stream. Two chunks are buffered ahead of the reader;
     * the next chunk is requested from the server only as the reader drains one. {@code read()}
     * returns -1 at the end; a failure of the read (missing object, lost connection) is thrown
     * from {@code read} as an {@link java.io.IOException} whose cause is the {@link IrodsException}.
     * <b>Close the stream</b>, also when stopping early: that closes the replica and releases the
     * connection.
     */
    public InputStream read(String logicalPath, ReadOptions opts) {
        requireWorkerThread();
        return new MultiInputStream(delegate.read(logicalPath, opts));
    }

    /** Writes the chunks of {@code data}; see {@link IrodsClient#write}. */
    public WriteResult write(String logicalPath, Multi<Buffer> data, WriteOptions opts) {
        requireWorkerThread();
        return block(delegate.write(logicalPath, data, opts));
    }

    /**
     * Writes {@code data} to a data object, reading it on the calling thread in pieces of
     * {@code chunkSize} bytes, one piece per request from the write. An {@link java.io.IOException}
     * from the stream fails the write with an {@link UncheckedIOException}, and the write drops
     * its connection, leaving the object not good (ruling R10). The stream is not closed.
     */
    public WriteResult write(String logicalPath, InputStream data, WriteOptions opts) {
        requireWorkerThread();
        InputStreamPublisher publisher = new InputStreamPublisher(data, delegate.options().chunkSize());
        CompletableFuture<WriteResult> result = new CompletableFuture<>();
        Cancellable running = delegate.write(logicalPath, Multi.createFrom().publisher(publisher), opts)
                .subscribe().with(result::complete, result::completeExceptionally);
        // Whatever ends the write (success, failure) also ends the pump, so it never waits forever.
        result.whenComplete((r, t) -> publisher.stop());
        try {
            publisher.pump();
        } catch (RuntimeException e) {
            running.cancel();
            result.completeExceptionally(e);
        }
        if (Thread.currentThread().isInterrupted() && !result.isDone()) {
            running.cancel();
            result.completeExceptionally(new InterruptedIOException("interrupted while writing"));
        }
        return block(Uni.createFrom().completionStage(result));
    }

    public WriteResult writeParallel(String logicalPath, long size, Function<Range, Multi<Buffer>> source,
            WriteOptions opts) {
        requireWorkerThread();
        return block(delegate.writeParallel(logicalPath, size, source, opts));
    }

    public WriteResult writeParallel(String logicalPath, long size, Function<Range, Multi<Buffer>> source,
            int streams, WriteOptions opts) {
        requireWorkerThread();
        return block(delegate.writeParallel(logicalPath, size, source, streams, opts));
    }

    public void createCollection(String path, boolean recursive) {
        requireWorkerThread();
        block(delegate.createCollection(path, recursive));
    }

    public void removeCollection(String path, RemoveOptions opts) {
        requireWorkerThread();
        block(delegate.removeCollection(path, opts));
    }

    /** Close the returned stream (try-with-resources) to release the connection if you stop early. */
    public Stream<IrodsEntry> list(String collection, ListOptions opts) {
        requireWorkerThread();
        return delegate.list(collection, opts).subscribe().asStream();
    }

    // ---- Metadata and permissions -------------------------------------------------------------

    public void addMetadata(IrodsEntity target, Avu avu) {
        requireWorkerThread();
        block(delegate.addMetadata(target, avu));
    }

    public void removeMetadata(IrodsEntity target, Avu avu) {
        requireWorkerThread();
        block(delegate.removeMetadata(target, avu));
    }

    public void setMetadata(IrodsEntity target, Avu avu) {
        requireWorkerThread();
        block(delegate.setMetadata(target, avu));
    }

    public void atomicMetadata(IrodsEntity target, List<AvuOperation> ops) {
        requireWorkerThread();
        block(delegate.atomicMetadata(target, ops));
    }

    /** Close the returned stream (try-with-resources) to release the connection if you stop early. */
    public Stream<Avu> metadata(IrodsEntity target) {
        requireWorkerThread();
        return delegate.metadata(target).subscribe().asStream();
    }

    public void setPermission(String path, String user, String zone, Permission p, boolean recursive) {
        requireWorkerThread();
        block(delegate.setPermission(path, user, zone, p, recursive));
    }

    public void atomicAcl(String path, List<AclOperation> ops) {
        requireWorkerThread();
        block(delegate.atomicAcl(path, ops));
    }

    // ---- Queries and rules --------------------------------------------------------------------

    public GenQuery2Result query(String genquery2, QueryOptions opts) {
        requireWorkerThread();
        return block(delegate.query(genquery2, opts));
    }

    /** Close the returned stream (try-with-resources) to stop paging early. */
    public Stream<List<String>> queryStream(String genquery2, QueryOptions opts) {
        requireWorkerThread();
        return delegate.queryStream(genquery2, opts).subscribe().asStream();
    }

    public SpecificQueryResult specificQuery(String alias, List<String> args) {
        requireWorkerThread();
        return block(delegate.specificQuery(alias, args));
    }

    public RuleResult executeRule(String ruleText, Map<String, String> inputs, List<String> outputs,
            RuleOptions opts) {
        requireWorkerThread();
        return block(delegate.executeRule(ruleText, inputs, outputs, opts));
    }

    // ---- Introspection and lifecycle ----------------------------------------------------------

    public IrodsClientOptions options() {
        return delegate.options();
    }

    public PoolStats poolStats() {
        return delegate.poolStats();
    }

    public ConnectionInfo serverInfo() {
        return delegate.serverInfo();
    }

    /** Closes the underlying client (pool and network client). */
    @Override
    public void close() {
        delegate.close();
    }
}
