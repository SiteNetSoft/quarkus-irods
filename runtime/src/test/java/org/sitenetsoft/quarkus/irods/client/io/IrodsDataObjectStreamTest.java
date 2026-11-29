package org.sitenetsoft.quarkus.irods.client.io;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import org.irods.irods4j.low_level.protocol.packing_instructions.BinBytesBuf_PI;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.IrodsException;
import org.sitenetsoft.quarkus.irods.client.codec.IrodsFrame;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.ApiNumbers;
import org.sitenetsoft.quarkus.irods.client.internal.Kvp;
import org.sitenetsoft.quarkus.irods.client.model.OpenMode;
import org.sitenetsoft.quarkus.irods.client.pool.IrodsPool;
import org.sitenetsoft.quarkus.irods.client.pool.PoolOptions;
import org.sitenetsoft.quarkus.irods.client.testing.FakeIrodsServer;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.subscription.Cancellable;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/**
 * The open hand-off of {@link IrodsDataObjectStream} (a stream is never lost, whenever the
 * subscriber cancels) and its fail-closed checks of server replies, against a scripted server.
 */
class IrodsDataObjectStreamTest {

    private static final String PATH = "/tempZone/home/rods/o.bin";
    private static final String GOOD_OPEN_INFO = "{\"replica_token\":\"tok\",\"data_object_info\":{\"replica_number\":0}}";

    private static Vertx vertx;
    private final PiCodec codec = new PiCodec();
    private final ExecutorService connectThread = Executors.newSingleThreadExecutor();
    private FakeIrodsServer server;
    private IrodsPool pool;

    /** The JSON the fake answers an open with. */
    private volatile String openInfo = GOOD_OPEN_INFO;
    /** When set, the fake answers an open with success but no body at all. */
    private volatile boolean openReplyWithoutBody;
    /** When set, the fake keeps the open reply in heldReply instead of sending it. */
    private volatile boolean holdOpenReply;
    private final AtomicReference<Buffer> heldReply = new AtomicReference<>();
    /** What the fake answers a read with: the claimed count and the bytes actually sent. */
    private volatile int readClaims;
    private volatile int readSends;

    @BeforeAll
    static void startVertx() {
        vertx = Vertx.vertx();
    }

    @AfterAll
    static void stopVertx() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @BeforeEach
    void start() {
        server = FakeIrodsServer.start(vertx).onFrame(this::answer);
        pool = new IrodsPool(vertx, PoolOptions.defaults(),
                () -> Uni.createFrom().item(server::connectRaw).runSubscriptionOn(connectThread),
                conn -> Uni.createFrom().voidItem());
    }

    @AfterEach
    void stop() throws Exception {
        pool.close().await().atMost(Duration.ofSeconds(5));
        server.close();
        connectThread.shutdownNow();
    }

    private List<Buffer> answer(IrodsFrame frame) {
        if (!"RODS_API_REQ".equals(frame.header().type)) {
            return List.of();
        }
        return switch (frame.header().intInfo) {
            case ApiNumbers.REPLICA_OPEN -> {
                if (openReplyWithoutBody) {
                    yield List.of(server.reply(3, null));
                }
                BinBytesBuf_PI info = new BinBytesBuf_PI();
                info.buf = openInfo;
                info.buflen = info.buf.length();
                Buffer reply = server.reply(3, info);
                if (holdOpenReply) {
                    heldReply.set(reply);
                    yield List.of();
                }
                yield List.of(reply);
            }
            case ApiNumbers.DATA_OBJ_READ -> List.of(server.replyWithBytes(readClaims, Buffer.buffer(new byte[readSends])));
            default -> List.of(server.reply(0, null));
        };
    }

    private Uni<IrodsDataObjectStream> open(Executor deliverOn) {
        return open(OpenMode.WRITE_TRUNCATE, deliverOn);
    }

    private Uni<IrodsDataObjectStream> open(OpenMode mode, Executor deliverOn) {
        return IrodsDataObjectStream.open(pool.acquire(), codec.json(), PATH, mode, new Kvp().build(), deliverOn);
    }

    private long count(int api) {
        return server.received().stream()
                .filter(f -> "RODS_API_REQ".equals(f.header().type) && f.header().intInfo == api)
                .count();
    }

    private static void awaitTrue(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(10);
        }
    }

    /** Exactly one close, connection back in the pool (and it stays that way). */
    private void assertClosedOnceAndReleased() throws InterruptedException {
        awaitTrue(() -> count(ApiNumbers.REPLICA_CLOSE) == 1 && pool.stats().active() == 0, "close and release");
        Thread.sleep(200);
        assertThat(count(ApiNumbers.REPLICA_CLOSE)).isEqualTo(1);
        assertThat(pool.stats().active()).isZero();
    }

    /**
     * A write replica that nobody took is abandoned (ruling R10): no REPLICA_CLOSE, the
     * connection is dropped and evicted (the server agent unlocks the replica as stale).
     */
    private void assertAbandonedAndEvicted() throws InterruptedException {
        assertThat(server.awaitClientClosed()).isTrue();
        awaitTrue(() -> pool.stats().active() == 0, "the release");
        Thread.sleep(200);
        assertThat(count(ApiNumbers.REPLICA_CLOSE)).isZero();
        assertThat(pool.stats().active()).isZero();
        assertThat(pool.stats().idle()).isZero();
    }

    private void cancelWhileOpenReplyIsHeld(Uni<?> uni) throws Exception {
        holdOpenReply = true;
        Cancellable subscription = uni.subscribe().with(item -> {
        }, failure -> {
        });
        awaitTrue(() -> heldReply.get() != null, "the open to be held");
        subscription.cancel();
        server.push(heldReply.get());
    }

    @Test
    void cancelDuringOpenAbandonsAWriteReplicaOnceItArrives() throws Exception {
        cancelWhileOpenReplyIsHeld(open(null));
        assertAbandonedAndEvicted();
    }

    @Test
    void cancelDuringOpenClosesAReadReplicaOnceItArrives() throws Exception {
        cancelWhileOpenReplyIsHeld(open(OpenMode.READ, null));
        assertClosedOnceAndReleased();
    }

    @Test
    void cancelDuringTheHopToTheCallerAbandonsTheWriteReplica() throws Exception {
        // A caller context that is busy: deliveries wait in this queue until the test runs them.
        ConcurrentLinkedQueue<Runnable> callerQueue = new ConcurrentLinkedQueue<>();
        AtomicReference<Object> received = new AtomicReference<>();
        Cancellable subscription = open(callerQueue::add).subscribe().with(received::set, received::set);
        awaitTrue(() -> !callerQueue.isEmpty(), "the delivery to be queued");

        subscription.cancel();
        callerQueue.poll().run();

        assertThat(received.get()).isNull();
        assertAbandonedAndEvicted();
    }

    @Test
    void theHopDeliversWhenNotCancelled() throws Exception {
        ConcurrentLinkedQueue<Runnable> callerQueue = new ConcurrentLinkedQueue<>();
        AtomicReference<IrodsDataObjectStream> received = new AtomicReference<>();
        open(callerQueue::add).subscribe().with(received::set);
        awaitTrue(() -> !callerQueue.isEmpty(), "the delivery to be queued");

        callerQueue.poll().run();

        assertThat(received.get()).isNotNull();
        assertThat(received.get().fd()).isEqualTo(3);
        assertThat(received.get().replicaToken()).isEqualTo("tok");
        Thread.sleep(200);
        assertThat(count(ApiNumbers.REPLICA_CLOSE)).isZero(); // still the caller's
        received.get().close(true, true, false).await().atMost(Duration.ofSeconds(5));
        assertClosedOnceAndReleased();
    }

    @Test
    void writerCancelledDuringOpenAbandonsTheReplica() throws Exception {
        cancelWhileOpenReplyIsHeld(DataObjectWriter.write(open(null), PATH,
                Multi.createFrom().item(Buffer.buffer("x")), 64 * 1024, false));
        assertAbandonedAndEvicted();
    }

    @Test
    void readerCancelledDuringOpenClosesTheReplica() throws Exception {
        cancelWhileOpenReplyIsHeld(DataObjectReader.read(open(OpenMode.READ, null), 0, -1, 64 * 1024)
                .collect().asList());
        assertClosedOnceAndReleased();
    }

    @Test
    void openReplyWithoutReplicaNumberFailsAndDropsTheConnection() throws Exception {
        openInfo = "{\"replica_token\":\"tok\",\"data_object_info\":{}}";

        assertThatThrownBy(() -> open(null).await().atMost(Duration.ofSeconds(5)))
                .isInstanceOf(IrodsException.class)
                .hasMessageContaining("replica_number");
        // The replica is open on the server but unknown to us: the connection is dropped, not reused.
        awaitTrue(() -> pool.stats().active() == 0, "the release");
        assertThat(pool.stats().idle()).isZero();
        assertThat(server.awaitClientClosed()).isTrue();
    }

    @Test
    void readReplyClaimingMoreBytesThanItCarriesFails() throws Exception {
        IrodsDataObjectStream stream = open(null).await().atMost(Duration.ofSeconds(5));
        readClaims = 10;
        readSends = 5;

        assertThatThrownBy(() -> stream.read(100).await().atMost(Duration.ofSeconds(5)))
                .isInstanceOf(IrodsException.class)
                .satisfies(e -> assertThat(((IrodsException) e).codeName()).isEqualTo("SYS_COPY_LEN_ERR"));

        stream.close(false, false, false).await().atMost(Duration.ofSeconds(5));
    }

    @Test
    void readReplyClaimingMoreBytesThanAskedForFails() throws Exception {
        IrodsDataObjectStream stream = open(null).await().atMost(Duration.ofSeconds(5));
        readClaims = 20;
        readSends = 20;

        assertThatThrownBy(() -> stream.read(10).await().atMost(Duration.ofSeconds(5)))
                .isInstanceOf(IrodsException.class);

        stream.close(false, false, false).await().atMost(Duration.ofSeconds(5));
    }

    @Test
    void openFailureMessageDoesNotCarryTheReplicaToken() throws Exception {
        // The token grants write access to the open replica: it must not end up in logs.
        openInfo = "{\"replica_token\":\"secret-token-123\",\"data_object_info\":{}}";

        assertThatThrownBy(() -> open(null).await().atMost(Duration.ofSeconds(5)))
                .isInstanceOf(IrodsException.class)
                .hasMessageContaining("replica_number")
                .hasMessageNotContaining("secret-token-123");
    }

    @Test
    void unparseableOpenReplyFailsWithIrodsExceptionAndDropsTheConnection() throws Exception {
        openInfo = "this is not JSON {";

        assertThatThrownBy(() -> open(null).await().atMost(Duration.ofSeconds(5)))
                .isInstanceOfSatisfying(IrodsException.class,
                        e -> assertThat(e.codeName()).isEqualTo("SYS_INTERNAL_ERR"));
        awaitTrue(() -> pool.stats().active() == 0, "the release");
        assertThat(pool.stats().idle()).isZero();
        assertThat(server.awaitClientClosed()).isTrue();
    }

    @Test
    void openReplyWithoutBodyFailsWithIrodsException() throws Exception {
        openReplyWithoutBody = true;

        assertThatThrownBy(() -> open(null).await().atMost(Duration.ofSeconds(5)))
                .isInstanceOfSatisfying(IrodsException.class,
                        e -> assertThat(e.codeName()).isEqualTo("SYS_INTERNAL_ERR"));
        assertThat(server.awaitClientClosed()).isTrue();
    }

    @Test
    void abandonIsPublicAndDropsTheConnectionWithoutAClose() throws Exception {
        // Low-level users need it: a close with all flags false would leave the replica locked (R10).
        assertThat(java.lang.reflect.Modifier.isPublic(
                IrodsDataObjectStream.class.getDeclaredMethod("abandon").getModifiers())).isTrue();

        IrodsDataObjectStream stream = open(null).await().atMost(Duration.ofSeconds(5));
        stream.abandon();

        assertAbandonedAndEvicted();
        assertThatThrownBy(() -> stream.write(Buffer.buffer("x")).await().atMost(Duration.ofSeconds(5)))
                .isInstanceOf(IllegalStateException.class);
    }
}
