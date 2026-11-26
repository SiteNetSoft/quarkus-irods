package org.sitenetsoft.quarkus.irods.client.pool;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;

import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.sitenetsoft.quarkus.irods.client.IrodsConnectionException;
import org.sitenetsoft.quarkus.irods.client.IrodsPoolExhaustedException;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;
import org.sitenetsoft.quarkus.irods.client.internal.ErrorMapping;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.subscription.UniEmitter;
import io.vertx.core.Context;
import io.vertx.core.Vertx;

/**
 * A bounded pool of iRODS connections that never blocks and never spins.
 * <p>
 * <b>Parking.</b> An acquire that cannot be served right away becomes a {@link Lease} in a FIFO
 * queue. It holds a Mutiny emitter (a promise) and an acquire-timeout timer, and nothing runs for
 * it until a connection is released, a slot frees up or its timer fires.
 * <p>
 * <b>Fairness and all-or-nothing.</b> A lease asks for n connections (n = 1 for
 * {@link #acquire()}). Only the head of the queue may be served, and only once n connections can
 * be had at once: {@code idle + (maxSize - total) >= n}. Nobody can overtake the head, and a
 * lease never holds part of what it needs while waiting for the rest, so two multi-connection
 * acquires cannot deadlock each other (Review Focus 2).
 * <p>
 * <b>Threading.</b> All pool state lives on one Vert.x event-loop context, created for the pool.
 * Public methods hop onto it with {@code runOnContext}; results of the connector and the
 * validator are moved back onto it with {@code emitOn}. One thread, so no locks. Only
 * {@link #stats()} is read from other threads, through a volatile snapshot.
 * <p>
 * <b>Lifecycle of a connection.</b> Created lazily by the connector when a lease needs one and
 * the pool is below {@code maxSize}. Released connections go back to idle unless they are broken,
 * past {@code maxLifetime} or the pool is closed; then they are disconnected (evicted). A
 * periodic reaper disconnects idle connections that are unused for {@code idleTimeout}, past
 * {@code maxLifetime}, or were closed by the server. An idle connection unused for longer than
 * {@code validationInterval} is probed with the validator before reuse; if the probe fails it is
 * evicted and one fresh connection is opened in its place (one retry, no more).
 * <p>
 * <b>Closing.</b> {@link #close()} fails all waiters with an {@link IrodsConnectionException}
 * ("pool is closed"; a closed pool is not a temporary shortage, so not
 * {@link IrodsPoolExhaustedException}), disconnects idle connections and makes later acquires
 * fail fast. Connections in use are disconnected when they are released.
 */
public final class IrodsPool {

    /** The reaper runs at least this often, also when idleTimeout is long. */
    private static final Duration MAX_REAPER_PERIOD = Duration.ofSeconds(30);

    private final Vertx vertx;
    private final Context context;
    private final PoolOptions options;
    private final Supplier<Uni<IrodsConnection>> connector;
    private final Function<IrodsConnection, Uni<Void>> validator;
    private final long reaperTimer;

    // ---- touched only on context ----
    /** Idle connections, most recently released first, so the least used ones age out at the end. */
    private final ArrayDeque<Entry> idle = new ArrayDeque<>();
    /** Parked leases, oldest first. */
    private final ArrayDeque<Lease> waiters = new ArrayDeque<>();
    /** Connections that exist or are being opened or validated: idle + in use + in preparation. */
    private int total;
    /** Connections handed out and not yet released. */
    private int active;
    private long acquisitions;
    private long timeouts;
    private boolean closed;

    /** Written on context after every change, read by {@link #stats()} from any thread. */
    private volatile PoolStats stats = new PoolStats(0, 0, 0, 0, 0);

    /**
     * @param connector opens a new logged-in connection (in production {@link IrodsConnector#connect})
     * @param validator a cheap request proving a long-idle connection still works
     */
    public IrodsPool(Vertx vertx, PoolOptions options, Supplier<Uni<IrodsConnection>> connector,
            Function<IrodsConnection, Uni<Void>> validator) {
        if (options.maxSize() < 1) {
            throw new IllegalArgumentException("maxSize must be at least 1, was " + options.maxSize());
        }
        this.vertx = vertx;
        this.options = options;
        this.connector = connector;
        this.validator = validator;
        // A context of our own rather than whatever context happened to create the pool.
        this.context = EventLoops.newContext(vertx);
        long period = Math.max(1, Math.min(options.idleTimeout().toMillis(), MAX_REAPER_PERIOD.toMillis()));
        this.reaperTimer = vertx.setPeriodic(period, id -> onContext(this::reap));
    }

    /** One connection; the caller must {@link PooledConnection#release()} it. */
    public Uni<PooledConnection> acquire() {
        return Uni.createFrom().deferred(() -> {
            var lease = new Lease(1);
            return park(lease)
                    .map(entries -> new PooledConnection(this, lease, entries.get(0).connection))
                    // Cancelled before the connection reached the caller: give it back.
                    .onCancellation().invoke(() -> endLease(lease, false));
        });
    }

    /**
     * Runs {@code fn} with one connection and releases it however {@code fn} ends (item, failure
     * or cancellation). If {@code fn} fails with an {@link IrodsConnectionException}, is
     * cancelled, or the connection is no longer usable, the connection is evicted instead of
     * returned.
     */
    public <T> Uni<T> withConnection(Function<IrodsConnection, Uni<T>> fn) {
        return withConnections(1, connections -> fn.apply(connections.get(0)));
    }

    /**
     * Runs {@code fn} with {@code n} connections, acquired all at once (all or nothing), and
     * releases them however {@code fn} ends. A cancelled {@code fn} (for example the caller's own
     * timeout) evicts its connections: a request of it may still be on the wire, and if the
     * server never answers, the next borrower's request would wait behind it forever. Opening a
     * new connection is cheap next to that. Fails right away with
     * {@link IllegalArgumentException} if {@code n} is below 1 or above {@code maxSize}: such a
     * request could never be served.
     */
    public <T> Uni<T> withConnections(int n, Function<List<IrodsConnection>, Uni<T>> fn) {
        if (n < 1 || n > options.maxSize()) {
            return Uni.createFrom().failure(new IllegalArgumentException(
                    "Cannot acquire " + n + " connections from a pool of at most " + options.maxSize()));
        }
        return Uni.createFrom().deferred(() -> {
            var lease = new Lease(n);
            return park(lease)
                    .flatMap(entries -> Uni.createFrom().deferred(() -> fn.apply(connectionsOf(entries))))
                    // The outermost step, so it runs exactly once whatever happens and wherever
                    // a cancellation arrives; endLease sorts out what the lease holds by then.
                    // Evict on a connection failure, and on cancellation (see the javadoc).
                    .onTermination().invoke((item, failure, cancelled) -> endLease(lease,
                            cancelled || failure instanceof IrodsConnectionException));
        });
    }

    /** Current counters. Safe from any thread. */
    public PoolStats stats() {
        return stats;
    }

    /**
     * Closes the pool: waiters fail, idle connections are disconnected (the Uni completes when
     * they are), later acquires fail at once, in-use connections are disconnected on release.
     * Closing twice is harmless. The connector is not closed; its owner does that.
     */
    public Uni<Void> close() {
        return Uni.createFrom().<List<Uni<Void>>>emitter(emitter -> onContext(() -> {
            List<Uni<Void>> disconnects = new ArrayList<>();
            if (!closed) {
                closed = true;
                vertx.cancelTimer(reaperTimer);
                Lease lease;
                while ((lease = waiters.poll()) != null) {
                    vertx.cancelTimer(lease.timer);
                    lease.state = LeaseState.ENDED;
                    lease.emitter.fail(closedError());
                }
                Entry entry;
                while ((entry = idle.poll()) != null) {
                    total--;
                    disconnects.add(entry.connection.disconnect());
                }
                updateStats();
            }
            emitter.complete(disconnects);
        })).flatMap(disconnects -> disconnects.isEmpty() ? Uni.createFrom().voidItem()
                : Uni.join().all(disconnects).andCollectFailures().replaceWithVoid());
    }

    // ------------------------------------------------------------------ leases

    private enum LeaseState {
        /** In the queue. */
        QUEUED,
        /** Taken out of the queue; its connections are being opened or validated. */
        PREPARING,
        /** Its connections were handed out. */
        SERVED,
        /** Released, cancelled, timed out or failed. Nothing more happens to it. */
        ENDED
    }

    /** One acquire of n connections: first a waiter in the queue, then the holder of its connections. */
    static final class Lease {
        final int n;
        // ---- touched only on context ----
        UniEmitter<? super List<Entry>> emitter;
        LeaseState state = LeaseState.QUEUED;
        /** The acquire-timeout timer; -1 until armed (Vert.x timer ids start at 0). */
        long timer = -1;
        /** The subscriber went away while the connections were being prepared. */
        boolean cancelled;
        /** The connections handed out (state SERVED). */
        List<Entry> entries = List.of();

        Lease(int n) {
            this.n = n;
        }
    }

    /** One pooled connection with the times the pool needs. */
    static final class Entry {
        final IrodsConnection connection;
        final long createdAt = System.nanoTime();
        /** When it was last released (or created); touched only on context. */
        long lastUsedAt = createdAt;

        Entry(IrodsConnection connection) {
            this.connection = connection;
        }
    }

    /** Parks the lease (on context) and completes with its connections once they are ready. */
    private Uni<List<Entry>> park(Lease lease) {
        return Uni.createFrom().emitter(emitter -> onContext(() -> {
            lease.emitter = emitter;
            // Mutiny passes the subscription downstream before running this callback, so the
            // subscriber may already have cancelled and endLease may have ended the lease.
            if (lease.state != LeaseState.QUEUED) {
                return;
            }
            if (closed) {
                lease.state = LeaseState.ENDED;
                emitter.fail(closedError());
                return;
            }
            // Set from the pool context, so the timer fires on it too.
            lease.timer = vertx.setTimer(Math.max(1, options.acquireTimeout().toMillis()), id -> timeout(lease));
            waiters.add(lease);
            drain();
        }));
    }

    /**
     * Ends a lease from any thread: the holder released its connections, or the subscriber went
     * away. Idempotent. What happens depends on how far the lease got.
     */
    void endLease(Lease lease, boolean evict) {
        onContext(() -> {
            switch (lease.state) {
                case QUEUED -> {
                    // Possibly not parked yet (cancelled before park ran): then there is nothing
                    // in the queue and no timer, and park will see ENDED and do nothing.
                    waiters.remove(lease);
                    if (lease.timer >= 0) {
                        vertx.cancelTimer(lease.timer);
                    }
                    lease.state = LeaseState.ENDED;
                }
                // prepared() sees the flag and puts the connections back.
                case PREPARING -> lease.cancelled = true;
                case SERVED -> {
                    lease.state = LeaseState.ENDED;
                    active -= lease.entries.size();
                    for (Entry entry : lease.entries) {
                        if (evict) {
                            discard(entry);
                        } else {
                            giveBack(entry);
                        }
                    }
                }
                case ENDED -> {
                }
            }
            drain();
        });
    }

    private void timeout(Lease lease) {
        if (lease.state != LeaseState.QUEUED) {
            return; // served in the meantime
        }
        waiters.remove(lease);
        lease.state = LeaseState.ENDED;
        timeouts++;
        int code = IRODSErrorCodes.USER_SOCK_CONNECT_TIMEDOUT;
        lease.emitter.fail(new IrodsPoolExhaustedException(code, ErrorMapping.codeName(code),
                "No connection available within " + options.acquireTimeout() + " (pool size " + options.maxSize() + ")",
                List.of()));
        drain(); // the next lease may now be at the head and servable
    }

    // ------------------------------------------------------------------ serving

    /** Serves leases from the head of the queue for as long as the head can be served. */
    private void drain() {
        while (!closed && !waiters.isEmpty()) {
            Lease head = waiters.peek();
            int available = idle.size() + (options.maxSize() - total);
            if (available < head.n) {
                break; // the head waits, and everyone behind it waits too
            }
            waiters.poll();
            vertx.cancelTimer(head.timer);
            serve(head);
        }
        updateStats();
    }

    /** Takes idle connections first, reserves slots for the rest, and prepares them all. */
    private void serve(Lease lease) {
        lease.state = LeaseState.PREPARING;
        List<Uni<Prepared>> parts = new ArrayList<>(lease.n);
        for (int i = 0; i < lease.n; i++) {
            Entry entry = idle.poll();
            if (entry == null) {
                total++; // this slot is ours while the new connection opens
            }
            parts.add(prepare(entry));
        }
        Uni.join().all(parts).andFailFast().subscribe().with(results -> prepared(lease, results));
    }

    /** A connection ready to hand out, or why there is none. Exactly one of the two is set. */
    private record Prepared(Entry entry, Throwable failure) {
    }

    /**
     * Readies one slot: an idle connection ({@code entry}), or a new one if {@code entry} is
     * null. Never fails: a failure comes back inside {@link Prepared}, with its slot freed.
     * Completes on context.
     */
    private Uni<Prepared> prepare(Entry entry) {
        Uni<Entry> ready;
        if (entry == null) {
            ready = open();
        } else if (!entry.connection.isUsable() || pastLifetime(entry)) {
            // Closed by the server while idle, or too old: replace it in the same slot.
            closeConnection(entry);
            ready = open();
        } else if (System.nanoTime() - entry.lastUsedAt > options.validationInterval().toNanos()) {
            ready = validate(entry);
        } else {
            ready = Uni.createFrom().item(entry);
        }
        return ready.map(e -> new Prepared(e, null))
                .onFailure().recoverWithItem(t -> new Prepared(null, t));
    }

    /**
     * Probes a long-idle connection. If the probe fails (or hangs past the acquire timeout) the
     * connection is evicted and one fresh connection is opened in its slot; that one is not
     * probed again, so there is at most one retry.
     */
    private Uni<Entry> validate(Entry entry) {
        return Uni.createFrom().deferred(() -> validator.apply(entry.connection))
                .ifNoItem().after(options.acquireTimeout()).fail()
                .emitOn(this::onContext)
                .replaceWith(entry)
                .onFailure().recoverWithUni(probeFailure -> {
                    closeConnection(entry);
                    return open();
                });
    }

    /** Opens a connection in an already reserved slot; on failure the slot is freed. On context. */
    private Uni<Entry> open() {
        return Uni.createFrom().deferred(connector::get)
                .emitOn(this::onContext)
                .map(Entry::new)
                .onFailure().invoke(t -> total--);
    }

    /** All slots of a lease are ready or failed (on context). */
    private void prepared(Lease lease, List<Prepared> results) {
        List<Entry> ready = new ArrayList<>(results.size());
        Throwable failure = null;
        for (Prepared p : results) {
            if (p.entry() != null) {
                ready.add(p.entry());
            } else if (failure == null) {
                failure = p.failure();
            }
        }
        if (closed) {
            ready.forEach(this::discard);
            lease.state = LeaseState.ENDED;
            lease.emitter.fail(closedError());
        } else if (failure != null || lease.cancelled) {
            // All or nothing: what did get ready goes back to idle for the next lease.
            ready.forEach(this::giveBack);
            lease.state = LeaseState.ENDED;
            if (failure != null) {
                lease.emitter.fail(failure);
            }
        } else {
            lease.state = LeaseState.SERVED;
            lease.entries = ready;
            active += ready.size();
            acquisitions += ready.size();
            // If the subscriber is gone this is ignored, and its cancellation calls endLease,
            // which finds the lease SERVED and gives the connections back.
            lease.emitter.complete(ready);
        }
        drain();
    }

    // ------------------------------------------------------------------ returning and evicting

    /** Back to idle, unless the connection must go. On context. */
    private void giveBack(Entry entry) {
        if (closed || !entry.connection.isUsable() || pastLifetime(entry)) {
            discard(entry);
            return;
        }
        entry.lastUsedAt = System.nanoTime();
        idle.addFirst(entry);
    }

    /** Disconnects idle connections that are unused too long, too old or already dead. On context. */
    private void reap() {
        long now = System.nanoTime();
        Iterator<Entry> it = idle.iterator();
        while (it.hasNext()) {
            Entry entry = it.next();
            boolean unused = now - entry.lastUsedAt >= options.idleTimeout().toNanos();
            if (unused || pastLifetime(entry) || !entry.connection.isUsable()) {
                it.remove();
                discard(entry);
            }
        }
        drain(); // freed slots may let the head lease open new connections
    }

    private boolean pastLifetime(Entry entry) {
        return System.nanoTime() - entry.createdAt >= options.maxLifetime().toNanos();
    }

    /** Frees the connection's slot and disconnects it. On context. */
    private void discard(Entry entry) {
        total--;
        closeConnection(entry);
    }

    /** Disconnects without freeing the slot (the caller reuses it). Never fails. */
    private static void closeConnection(Entry entry) {
        entry.connection.disconnect().subscribe().with(v -> {
        }, t -> {
        });
    }

    // ------------------------------------------------------------------ helpers

    private static List<IrodsConnection> connectionsOf(List<Entry> entries) {
        return entries.stream().map(e -> e.connection).toList();
    }

    /** Runs {@code action} on the pool's context. Also usable as an Executor for emitOn. */
    private void onContext(Runnable action) {
        context.runOnContext(v -> action.run());
    }

    private void updateStats() {
        stats = new PoolStats(active, idle.size(), waiters.size(), acquisitions, timeouts);
    }

    private static IrodsConnectionException closedError() {
        int code = IRODSErrorCodes.USER_SOCK_CONNECT_ERR;
        return new IrodsConnectionException(code, ErrorMapping.codeName(code), "Connection pool is closed", List.of());
    }
}
