package org.sitenetsoft.quarkus.irods.client.pool;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;

import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.IrodsConnectionException;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials.Password;
import org.sitenetsoft.quarkus.irods.client.IrodsPoolExhaustedException;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;
import org.sitenetsoft.quarkus.irods.client.testing.FakeIrodsServer;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.subscription.Cancellable;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/**
 * The pool with a stub connector (real sockets to a silent fake server, so connections can
 * break and be disconnected for real) and, for the reconnect case, the real connector.
 */
class IrodsPoolTest {

    private static final Duration LONG = Duration.ofMinutes(5);
    private static final Function<IrodsConnection, Uni<Void>> NO_VALIDATION = c -> Uni.createFrom().voidItem();

    private static Vertx vertx;
    private FakeIrodsServer server;
    private IrodsPool pool;

    /** connectRaw blocks, so the stub connector runs it here, one at a time, off the event loop. */
    private final ExecutorService connectThread = Executors.newSingleThreadExecutor();
    private final AtomicInteger connects = new AtomicInteger();
    /** Connects the stub connector failed on purpose (with connectFailure). */
    private final AtomicInteger failedConnects = new AtomicInteger();
    /** When set, the stub connector fails with it instead of connecting. */
    private volatile RuntimeException connectFailure;
    /** When set, the stub connector waits for it before connecting (an open in progress). */
    private volatile CompletableFuture<Void> connectGate;

    @BeforeAll
    static void startVertx() {
        vertx = Vertx.vertx();
    }

    @AfterAll
    static void stopVertx() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @BeforeEach
    void startServer() {
        server = FakeIrodsServer.start(vertx); // never answers: RODS_DISCONNECT needs no reply
    }

    @AfterEach
    void stop() throws Exception {
        if (pool != null) {
            pool.close().subscribeAsCompletionStage().get(5, TimeUnit.SECONDS);
        }
        server.close();
        connectThread.shutdownNow();
    }

    // ------------------------------------------------------------ helpers

    private Supplier<Uni<IrodsConnection>> stubConnector() {
        return () -> Uni.createFrom().item(() -> {
            connects.incrementAndGet();
            // Whether this connect fails is decided when it starts, so a test may reset
            // connectFailure while this connect still waits at the gate.
            RuntimeException failure = connectFailure;
            CompletableFuture<Void> gate = connectGate;
            if (gate != null) {
                gate.join();
            }
            if (failure != null) {
                failedConnects.incrementAndGet();
                throw failure;
            }
            return server.connectRaw();
        }).runSubscriptionOn(connectThread);
    }

    private static PoolOptions options(int maxSize, Duration acquireTimeout, Duration idleTimeout, Duration maxLifetime,
            Duration validationInterval) {
        return new PoolOptions(maxSize, acquireTimeout, idleTimeout, maxLifetime, validationInterval);
    }

    private static PoolOptions maxSize(int maxSize) {
        return options(maxSize, Duration.ofSeconds(30), LONG, LONG, LONG);
    }

    private IrodsPool pool(PoolOptions o) {
        pool = new IrodsPool(vertx, o, stubConnector(), NO_VALIDATION);
        return pool;
    }

    private static <T> T await(Uni<T> uni) throws Exception {
        return uni.subscribeAsCompletionStage().get(5, TimeUnit.SECONDS);
    }

    private static Throwable failureOf(CompletableFuture<?> f) {
        try {
            f.get(5, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        throw new AssertionError("expected a failure");
    }

    private static void eventually(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("condition not met within 5 s");
            }
            Thread.sleep(10);
        }
    }

    private static IrodsConnectionException connectionError() {
        int code = IRODSErrorCodes.SYS_SOCK_READ_ERR;
        return new IrodsConnectionException(code, "SYS_SOCK_READ_ERR", "probe failed", List.of());
    }

    // ------------------------------------------------------------ parking and FIFO

    @Test
    void waitersParkAndAreServedFifo() throws Exception {
        pool(maxSize(1));
        PooledConnection a = await(pool.acquire());
        var served = new CopyOnWriteArrayList<String>();

        CompletableFuture<PooledConnection> b = pool.acquire().invoke(x -> served.add("B")).subscribeAsCompletionStage();
        eventually(() -> pool.stats().waiters() == 1); // B is queued before C subscribes
        CompletableFuture<PooledConnection> c = pool.acquire().invoke(x -> served.add("C")).subscribeAsCompletionStage();
        eventually(() -> pool.stats().waiters() == 2);

        Thread.sleep(100);
        assertThat(b).isNotDone();
        assertThat(c).isNotDone();
        assertThat(pool.stats().waiters()).isEqualTo(2);

        a.release();
        PooledConnection pb = b.get(5, TimeUnit.SECONDS);
        assertThat(served).containsExactly("B");
        assertThat(c).isNotDone();

        pb.release();
        c.get(5, TimeUnit.SECONDS).release();
        assertThat(served).containsExactly("B", "C");
        assertThat(connects).hasValue(1); // one connection, handed on three times
        assertThat(pool.stats().acquisitions()).isEqualTo(3);
    }

    @Test
    void acquireTimesOut() throws Exception {
        pool(options(1, Duration.ofMillis(100), LONG, LONG, LONG));
        PooledConnection a = await(pool.acquire());

        Throwable t = failureOf(pool.acquire().subscribeAsCompletionStage());

        assertThat(t).isInstanceOf(IrodsPoolExhaustedException.class);
        assertThat(pool.stats().timeouts()).isEqualTo(1);
        assertThat(pool.stats().waiters()).isZero();
        a.release();
    }

    @Test
    void cancelledWaiterLeavesTheQueue() throws Exception {
        pool(maxSize(1));
        PooledConnection a = await(pool.acquire());
        Cancellable b = pool.acquire().subscribe().with(x -> {
            throw new AssertionError("cancelled waiter must not be served");
        });
        eventually(() -> pool.stats().waiters() == 1);
        CompletableFuture<PooledConnection> c = pool.acquire().subscribeAsCompletionStage();
        eventually(() -> pool.stats().waiters() == 2);

        b.cancel(); // the head of the queue goes away
        eventually(() -> pool.stats().waiters() == 1);
        a.release();

        c.get(5, TimeUnit.SECONDS).release(); // C was not blocked by the cancelled head
    }

    @Test
    void cancelledBeforeParkedLeaksNothing() throws Exception {
        pool(maxSize(1));
        // Mutiny hands the subscription downstream before the emitter callback (which parks the
        // lease) runs, so a cancel inside onSubscribe arrives before the lease is in the queue.
        for (int i = 0; i < 3; i++) {
            pool.acquire().onSubscription().invoke(s -> s.cancel()).subscribe().with(x -> {
                throw new AssertionError("cancelled acquire must not be served");
            }, t -> {
            });
            pool.withConnection(c -> Uni.createFrom().item(1)).onSubscription().invoke(s -> s.cancel())
                    .subscribe().with(x -> {
                    }, t -> {
                    });
        }
        Thread.sleep(100); // let the posted park tasks run

        assertThat(pool.stats().waiters()).isZero();
        assertThat(pool.stats().active()).isZero();
        assertThat(connects).hasValue(0); // nothing was served
        // The only slot is still free.
        PooledConnection a = await(pool.acquire());
        a.release();
        eventually(() -> pool.stats().active() == 0 && pool.stats().idle() == 1);
    }

    @Test
    void noBusySpin() throws Exception {
        assertThat(ManagementFactory.getThreadMXBean().isThreadCpuTimeSupported()).isTrue();
        pool(maxSize(1));
        // Warm up the pool's code paths and the measurement itself, so JIT work is not measured.
        for (int i = 0; i < 200; i++) {
            await(pool.acquire()).release();
        }
        assertThat(eventLoopCpuNanos()).isPositive(); // the measurement sees the event loops at all

        PooledConnection a = await(pool.acquire());
        List<CompletableFuture<PooledConnection>> parked = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            parked.add(pool.acquire().subscribeAsCompletionStage());
        }
        eventually(() -> pool.stats().waiters() == 50);

        long before = eventLoopCpuNanos();
        Thread.sleep(500);
        long used = eventLoopCpuNanos() - before;

        // Parked waiters are promises: nothing runs until a release or a timer.
        assertThat(used).isLessThan(TimeUnit.MILLISECONDS.toNanos(100));
        assertThat(parked).noneMatch(CompletableFuture::isDone);
        a.release();
        for (var f : parked) {
            f.get(5, TimeUnit.SECONDS).release();
        }
    }

    /** CPU time used so far by all Vert.x event-loop threads. */
    private static long eventLoopCpuNanos() {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        long total = 0;
        for (Thread t : Thread.getAllStackTraces().keySet()) {
            if (t.getName().startsWith("vert.x-eventloop-thread")) {
                long cpu = threads.getThreadCpuTime(t.threadId());
                if (cpu > 0) {
                    total += cpu;
                }
            }
        }
        return total;
    }

    // ------------------------------------------------------------ eviction and reaping

    @Test
    void brokenConnectionEvictedOnRelease() throws Exception {
        pool(maxSize(1));
        PooledConnection a = await(pool.acquire());
        IrodsConnection first = a.connection();

        first.markBroken();
        a.release();
        a.release(); // idempotent: must not free the slot twice

        eventually(() -> pool.stats().active() == 0);
        assertThat(pool.stats().idle()).isZero();
        PooledConnection b = await(pool.acquire());
        assertThat(b.connection()).isNotSameAs(first);
        assertThat(connects).hasValue(2);
        // Still one slot: a second acquire has to wait.
        assertThat(failureOf(pool.acquire().ifNoItem().after(Duration.ofMillis(200)).fail()
                .subscribeAsCompletionStage())).isInstanceOf(io.smallrye.mutiny.TimeoutException.class);
        b.release();
    }

    @Test
    void idleConnectionReapedAfterIdleTimeout() throws Exception {
        pool(options(2, Duration.ofSeconds(30), Duration.ofMillis(200), LONG, LONG));
        PooledConnection a = await(pool.acquire());
        IrodsConnection first = a.connection();
        a.release();
        eventually(() -> pool.stats().idle() == 1); // release hops onto the pool's context

        eventually(() -> pool.stats().idle() == 0);
        eventually(() -> !first.isUsable()); // disconnected, not just forgotten

        await(pool.acquire()).release();
        assertThat(connects).hasValue(2);
    }

    @Test
    void connectionPastMaxLifetimeClosedOnRelease() throws Exception {
        pool(options(1, Duration.ofSeconds(30), LONG, Duration.ofMillis(200), LONG));
        PooledConnection a = await(pool.acquire());
        IrodsConnection first = a.connection();

        Thread.sleep(300);
        assertThat(first.isUsable()).isTrue(); // never closed while in use
        a.release();

        eventually(() -> !first.isUsable());
        assertThat(pool.stats().idle()).isZero();
        await(pool.acquire()).release();
        assertThat(connects).hasValue(2);
    }

    // ------------------------------------------------------------ validation

    @Test
    void validationRunsWhenIdleLongerThanInterval() throws Exception {
        var probes = new AtomicInteger();
        pool = new IrodsPool(vertx, options(1, Duration.ofSeconds(30), LONG, LONG, Duration.ofMillis(50)),
                stubConnector(), c -> {
                    probes.incrementAndGet();
                    return Uni.createFrom().failure(connectionError());
                });

        PooledConnection a = await(pool.acquire()); // new: not validated
        IrodsConnection first = a.connection();
        a.release();
        assertThat(probes).hasValue(0);
        Thread.sleep(100);

        PooledConnection b = await(pool.acquire());
        assertThat(probes).hasValue(1);
        assertThat(b.connection()).isNotSameAs(first); // evicted, replaced by a fresh one
        assertThat(connects).hasValue(2);
        eventually(() -> !first.isUsable());
        b.release();
        Thread.sleep(100);

        // At most one retry: probe fails, the fresh connection fails, and so does the acquire.
        connectFailure = connectionError();
        Throwable t = failureOf(pool.acquire().subscribeAsCompletionStage());
        assertThat(t).isSameAs(connectFailure);
        assertThat(probes).hasValue(2);
        assertThat(connects).hasValue(3);

        // No slot leaked.
        connectFailure = null;
        await(pool.acquire()).release();
        eventually(() -> pool.stats().active() == 0);
    }

    // ------------------------------------------------------------ connector failure, close

    @Test
    void connectorFailureFreesTheSlot() throws Exception {
        pool(maxSize(1));
        connectFailure = connectionError();
        assertThat(failureOf(pool.acquire().subscribeAsCompletionStage())).isSameAs(connectFailure);

        connectFailure = null;
        await(pool.acquire()).release(); // the slot came back
        assertThat(connects).hasValue(2);
    }

    @Test
    void closeFailsWaitersAndLaterAcquires() throws Exception {
        pool(maxSize(1));
        PooledConnection a = await(pool.acquire());
        CompletableFuture<PooledConnection> waiter = pool.acquire().subscribeAsCompletionStage();
        eventually(() -> pool.stats().waiters() == 1);

        await(pool.close());

        assertThat(failureOf(waiter)).isInstanceOf(IrodsConnectionException.class).hasMessageContaining("closed");
        assertThat(failureOf(pool.acquire().subscribeAsCompletionStage()))
                .isInstanceOf(IrodsConnectionException.class);
        assertThat(a.connection().isUsable()).isTrue(); // in use: closed only on release
        a.release();
        eventually(() -> !a.connection().isUsable());
    }

    // ------------------------------------------------------------ withConnection(s)

    @Test
    void withConnectionReleasesOnSuccessAndEvictsOnConnectionError() throws Exception {
        pool(maxSize(1));
        String result = await(pool.withConnection(c -> Uni.createFrom().item("ok")));
        assertThat(result).isEqualTo("ok");
        eventually(() -> pool.stats().idle() == 1); // release hops onto the pool's context

        // A plain failure returns the connection; a connection failure evicts it.
        assertThat(failureOf(pool.withConnection(c -> Uni.createFrom().failure(new IllegalStateException("x")))
                .subscribeAsCompletionStage())).isInstanceOf(IllegalStateException.class);
        eventually(() -> pool.stats().idle() == 1 && pool.stats().active() == 0);
        assertThat(failureOf(pool.withConnection(c -> Uni.createFrom().failure(connectionError()))
                .subscribeAsCompletionStage())).isInstanceOf(IrodsConnectionException.class);
        eventually(() -> pool.stats().idle() == 0);
        assertThat(pool.stats().active()).isZero();

        // Cancelled while running: released too, and evicted (see the next test for why).
        Cancellable running = pool.withConnection(c -> Uni.createFrom().nothing()).subscribe().with(x -> {
        });
        eventually(() -> pool.stats().active() == 1);
        running.cancel();
        eventually(() -> pool.stats().active() == 0 && pool.stats().idle() == 0);
    }

    @Test
    void cancelledCallEvictsItsConnectionInsteadOfPoolingIt() throws Exception {
        pool(maxSize(1));
        var used = new CompletableFuture<IrodsConnection>();
        // The fake server never answers, like a hung agent: the request stays on the wire.
        Cancellable running = pool.withConnection(c -> {
            used.complete(c);
            return c.request(700, null, Buffer.buffer());
        }).subscribe().with(x -> {
        });
        IrodsConnection first = used.get(5, TimeUnit.SECONDS);
        eventually(() -> pool.stats().active() == 1);

        running.cancel(); // e.g. the caller's own timeout

        eventually(() -> pool.stats().active() == 0);
        assertThat(pool.stats().idle()).isZero();
        eventually(() -> !first.isUsable());
        // The next caller gets a fresh connection, not one stuck behind the unanswered request.
        IrodsConnection next = await(pool.withConnection(c -> Uni.createFrom().item(c)));
        assertThat(next).isNotSameAs(first);
        assertThat(connects).hasValue(2);
    }

    // ------------------------------------------------------------ cancel or close while preparing (T8)

    @Test
    void cancelWhilePreparingReturnsTheNewConnectionToIdle() throws Exception {
        pool(maxSize(1));
        connectGate = new CompletableFuture<>();
        Cancellable acquire = pool.acquire().subscribe().with(x -> {
            throw new AssertionError("a cancelled acquire must not be served");
        });
        eventually(() -> connects.get() == 1); // the lease is PREPARING: its connection is opening

        acquire.cancel();
        connectGate.complete(null); // the open finishes after the cancel

        eventually(() -> pool.stats().idle() == 1);
        assertThat(pool.stats().active()).isZero();
        await(pool.acquire()).release(); // the slot is usable again, no second connect
        assertThat(connects).hasValue(1);
    }

    @Test
    void cancelWhilePreparingWithAFailedOpenFreesTheSlot() throws Exception {
        pool(maxSize(1));
        connectGate = new CompletableFuture<>();
        connectFailure = connectionError();
        Cancellable acquire = pool.acquire().subscribe().with(x -> {
        }, t -> {
        });
        eventually(() -> connects.get() == 1);

        acquire.cancel();
        connectGate.complete(null);
        // Wait for the failed open itself; active() is 0 all along (PREPARING is not active).
        eventually(() -> failedConnects.get() == 1);

        connectFailure = null;
        connectGate = null;
        // A pool of one: this is served only if the failed open freed its reserved slot (if the
        // failure is still being handed back, the acquire waits for it in the queue).
        await(pool.acquire()).release();
        assertThat(connects).hasValue(2); // a fresh connect: nothing from the failed open was pooled
        assertThat(failedConnects).hasValue(1);
    }

    @Test
    void closeWhilePreparingDisconnectsTheNewConnection() throws Exception {
        pool(maxSize(1));
        connectGate = new CompletableFuture<>();
        CompletableFuture<PooledConnection> acquire = pool.acquire().subscribeAsCompletionStage();
        eventually(() -> connects.get() == 1);

        CompletableFuture<Void> closing = pool.close().subscribeAsCompletionStage();
        connectGate.complete(null);

        assertThat(failureOf(acquire)).isInstanceOf(IrodsConnectionException.class).hasMessageContaining("closed");
        closing.get(5, TimeUnit.SECONDS);
        assertThat(server.awaitClientClosed()).isTrue();
        pool = null;
    }

    @Test
    void loginThatHangsDoesNotPinThePoolSlot() throws Exception {
        var fake = new FakeLoginServer(vertx);
        fake.authHangs = true;
        var connector = new IrodsConnector(vertx, fake.optionsBuilder().connectTimeout(Duration.ofMillis(300)).build(),
                new PiCodec(), () -> Uni.createFrom().item(new Password(FakeLoginServer.PASSWORD)));
        pool = new IrodsPool(vertx, maxSize(1), connector::connect, NO_VALIDATION);
        try {
            // The login gets no answer: the acquire fails once the connect timeout passes,
            // well before the 30 s acquire timeout.
            assertThat(failureOf(pool.acquire().subscribeAsCompletionStage()))
                    .isInstanceOf(IrodsConnectionException.class);

            // Cancelled while the login hangs: the slot is freed once the timeout passes.
            Cancellable cancelled = pool.acquire().subscribe().with(x -> {
            }, t -> {
            });
            Thread.sleep(50);
            cancelled.cancel();

            fake.authHangs = false; // the server recovers
            await(pool.acquire()).release(); // the single slot was not leaked
        } finally {
            await(pool.close());
            pool = null;
            await(connector.close());
            fake.close();
        }
    }

    @Test
    void withConnectionsIsAllOrNothing() throws Exception {
        pool(maxSize(4));
        var held = new AtomicInteger();
        var maxHeld = new AtomicInteger();
        Function<List<IrodsConnection>, Uni<Integer>> transfer = conns -> {
            maxHeld.accumulateAndGet(held.addAndGet(conns.size()), Math::max);
            return Uni.createFrom().item(conns.size()).onItem().delayIt().by(Duration.ofMillis(200))
                    .invoke(() -> held.addAndGet(-conns.size()));
        };

        CompletableFuture<Integer> first = pool.withConnections(3, transfer).subscribeAsCompletionStage();
        CompletableFuture<Integer> second = pool.withConnections(3, transfer).subscribeAsCompletionStage();

        // Both finish, one after the other (3 + 3 > 4), without deadlock.
        assertThat(first.get(2, TimeUnit.SECONDS)).isEqualTo(3);
        assertThat(second.get(2, TimeUnit.SECONDS)).isEqualTo(3);
        assertThat(maxHeld).hasValue(3);
        eventually(() -> pool.stats().active() == 0);
        assertThat(connects.get()).isLessThanOrEqualTo(4);

        assertThat(failureOf(pool.withConnections(5, transfer).subscribeAsCompletionStage()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ------------------------------------------------------------ reconnect (Review Focus 5)

    @Test
    void serverClosedIdleConnectionIsTransparent() throws Exception {
        var fake = new FakeLoginServer(vertx);
        var authenticatorCalls = new AtomicInteger();
        var connector = new IrodsConnector(vertx, fake.options(), new PiCodec(), () -> {
            authenticatorCalls.incrementAndGet();
            return Uni.createFrom().item(new Password(FakeLoginServer.PASSWORD));
        });
        pool = new IrodsPool(vertx, maxSize(1), connector::connect, NO_VALIDATION);
        try {
            // A real request through the pool (the fake answers any API call with status 0).
            Function<IrodsConnection, Uni<IrodsConnection>> ping = c -> c.request(700, null, Buffer.buffer())
                    .replaceWith(c);
            IrodsConnection first = await(pool.withConnection(ping));

            fake.server.closeClientSocket(); // agent timeout or server restart while idle
            eventually(() -> !first.isUsable());

            IrodsConnection second = await(pool.withConnection(ping)); // no error for the caller
            assertThat(second).isNotSameAs(first);
            assertThat(second.info().loggedIn()).isTrue();
            // Re-authenticated with the cached session token, not the authenticator.
            assertThat(fake.logins).containsExactly("password", "token:tok-1");
            assertThat(authenticatorCalls).hasValue(1);
        } finally {
            await(pool.close());
            pool = null;
            await(connector.close());
            fake.close();
        }
    }
}
