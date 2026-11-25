package org.sitenetsoft.quarkus.irods.client.connection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.irods.irods4j.low_level.protocol.packing_instructions.INT_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.RErrMsg_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.RError_PI;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.IrodsConnectionException;
import org.sitenetsoft.quarkus.irods.client.IrodsException;
import org.sitenetsoft.quarkus.irods.client.IrodsPermissionException;
import org.sitenetsoft.quarkus.irods.client.testing.FakeIrodsServer;

import io.smallrye.mutiny.TimeoutException;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/**
 * In these tests the fake server answers a request for API number N with a reply whose
 * intInfo is N, so each reply can be matched to the request that caused it.
 */
class IrodsConnectionTest {

    private static Vertx vertx;
    private FakeIrodsServer server;
    private IrodsConnection conn;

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
        server = FakeIrodsServer.start(vertx);
    }

    @AfterEach
    void stopServer() {
        server.close();
    }

    private static INT_PI intPi(int v) {
        var pi = new INT_PI();
        pi.myInt = v;
        return pi;
    }

    private static <T> T await(CompletableFuture<T> f) throws Exception {
        return f.get(5, TimeUnit.SECONDS);
    }

    private static Throwable failureOf(CompletableFuture<?> f) {
        try {
            f.get(5, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (Exception e) {
            throw new AssertionError("expected the future to fail, got " + e);
        }
        throw new AssertionError("expected the future to fail, but it succeeded");
    }

    private CompletableFuture<IrodsReply> request(int apiNumber) {
        return conn.request(apiNumber, intPi(apiNumber), Buffer.buffer()).subscribeAsCompletionStage();
    }

    @Test
    void requestReturnsReply() throws Exception {
        server.onFrame(f -> List.of(server.reply(7, intPi(42))));
        conn = server.connectRaw();

        IrodsReply reply = await(request(100));

        assertThat(reply.intInfo()).isEqualTo(7);
        assertThat(reply.body(INT_PI.class).myInt).isEqualTo(42);
        assertThat(server.received()).hasSize(1);
        assertThat(server.received().get(0).header().type).isEqualTo("RODS_API_REQ");
        assertThat(server.received().get(0).header().intInfo).isEqualTo(100);
        assertThat(conn.isUsable()).isTrue();
    }

    @Test
    void negativeIntInfoFailsWithMappedExceptionAndServerMessages() {
        var msg = new RErrMsg_PI();
        msg.status = -818000;
        msg.msg = "denied";
        var err = new RError_PI();
        err.count = 1;
        err.RErrMsg_PI = List.of(msg);
        server.onFrame(f -> List.of(server.reply(-818000, null, err)));
        conn = server.connectRaw();

        Throwable t = failureOf(request(1));

        assertThat(t).isInstanceOf(IrodsPermissionException.class);
        assertThat(((IrodsException) t).serverMessages()).isEqualTo(List.of("denied"));
        assertThat(((IrodsException) t).code()).isEqualTo(-818000);
        // A permission error is not a connection error: the connection stays usable.
        assertThat(conn.isUsable()).isTrue();
    }

    @Test
    void secondRequestWaitsForFirstReply() throws Exception {
        var reply1Sent = new AtomicBoolean();
        var frame2CameAfterReply1 = new AtomicBoolean();
        server.onFrame(f -> {
            int api = f.header().intInfo;
            if (api == 1) {
                // Answer request 1 late, so request 2 had every chance to overtake it.
                vertx.setTimer(100, id -> {
                    reply1Sent.set(true);
                    server.push(server.reply(1, intPi(1)));
                });
                return List.of();
            }
            frame2CameAfterReply1.set(reply1Sent.get());
            return List.of(server.reply(api, intPi(api)));
        });
        conn = server.connectRaw();

        var first = request(1);
        var second = request(2);

        assertThat(await(first).intInfo()).isEqualTo(1);
        assertThat(await(second).intInfo()).isEqualTo(2);
        assertThat(frame2CameAfterReply1).isTrue();
    }

    @Test
    void socketCloseFailsInFlightAndQueued() {
        server.onFrame(f -> {
            server.closeClientSocket();
            return List.of();
        });
        conn = server.connectRaw();

        var inFlight = request(1);
        var queued = request(2);

        assertThat(failureOf(inFlight)).isInstanceOf(IrodsConnectionException.class);
        assertThat(failureOf(queued)).isInstanceOf(IrodsConnectionException.class);
        assertThat(conn.isUsable()).isFalse();
        // Fail closed: a broken connection rejects new work at once.
        assertThat(failureOf(request(3))).isInstanceOf(IrodsConnectionException.class);
    }

    @Test
    void bodyWithoutTargetClassIsDrained() throws Exception {
        server.onFrame(f -> List.of(server.reply(f.header().intInfo, intPi(f.header().intInfo))));
        conn = server.connectRaw();

        await(request(1)); // the body of reply 1 is never read
        IrodsReply second = await(request(2));

        assertThat(second.intInfo()).isEqualTo(2);
        assertThat(second.body(INT_PI.class).myInt).isEqualTo(2);
    }

    @Test
    void emptyBodyCannotBeRead() throws Exception {
        server.onFrame(f -> List.of(server.reply(0, null)));
        conn = server.connectRaw();

        IrodsReply reply = await(conn.request(1, null, Buffer.buffer()).subscribeAsCompletionStage());

        assertThat(server.received().get(0).body().length()).isZero();
        assertThatThrownBy(() -> reply.body(INT_PI.class)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void cancelledRequestDoesNotDesyncNextReply() throws Exception {
        var reply1Sent = new AtomicBoolean();
        var frame2CameAfterReply1 = new AtomicBoolean();
        server.onFrame(f -> {
            int api = f.header().intInfo;
            if (api == 1) {
                vertx.setTimer(200, id -> {
                    reply1Sent.set(true);
                    server.push(server.reply(1, intPi(1)));
                });
                return List.of();
            }
            frame2CameAfterReply1.set(reply1Sent.get());
            return List.of(server.reply(api, intPi(api)));
        });
        conn = server.connectRaw();

        var first = conn.request(1, intPi(1), Buffer.buffer())
                .ifNoItem().after(Duration.ofMillis(50)).fail()
                .subscribeAsCompletionStage();
        var second = request(2);

        assertThat(failureOf(first)).isInstanceOf(TimeoutException.class);
        assertThat(await(second).intInfo()).isEqualTo(2);
        // Request 2 was held back until the late reply 1 had arrived and been dropped.
        assertThat(frame2CameAfterReply1).isTrue();
        assertThat(conn.isUsable()).isTrue();
    }

    @Test
    void unsolicitedReplyBreaksConnection() throws Exception {
        conn = server.connectRaw();

        server.push(server.reply(5, null));

        long deadline = System.currentTimeMillis() + 5000;
        while (conn.isUsable() && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertThat(conn.isUsable()).isFalse();
    }

    @Test
    void headerErrorReplyMarksBroken() {
        server.onFrame(f -> List.of(server.reply(-4000, null))); // SYS_HEADER_READ_LEN_ERR
        conn = server.connectRaw();

        assertThat(failureOf(request(1))).isInstanceOf(IrodsConnectionException.class);
        assertThat(conn.isUsable()).isFalse();
    }

    @Test
    void socketCodeInsideAReplyLeavesConnectionUsable() {
        // A rule's fail(-1000) arrives as an ordinary reply with that status.
        server.onFrame(f -> List.of(server.reply(-1000, null)));
        conn = server.connectRaw();

        assertThat(failureOf(request(1))).isInstanceOf(IrodsException.class)
                .isNotInstanceOf(IrodsConnectionException.class);
        assertThat(conn.isUsable()).isTrue();
        assertThat(failureOf(request(2))).isInstanceOf(IrodsException.class); // still answered
    }

    @Test
    void disconnectSendsRodsDisconnectAndMakesUnusable() throws Exception {
        conn = server.connectRaw();

        await(conn.disconnect().subscribeAsCompletionStage());

        assertThat(conn.isUsable()).isFalse();
        long deadline = System.currentTimeMillis() + 5000;
        while (server.received().isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertThat(server.received()).extracting(f -> f.header().type).containsExactly("RODS_DISCONNECT");
    }

    @Test
    void wrongReplyTypeFailsClosedBeforeSendingNextRequest() throws Exception {
        server.onFrame(f -> List.of(server.frame("RODS_VERSION", 0)));
        conn = server.connectRaw();

        var first = request(1);
        var queued = request(2);

        assertThat(failureOf(first)).isInstanceOf(IrodsConnectionException.class);
        assertThat(failureOf(queued)).isInstanceOf(IrodsConnectionException.class);
        assertThat(conn.isUsable()).isFalse();
        Thread.sleep(100); // give a wrongly sent frame 2 time to reach the server
        assertThat(server.received()).hasSize(1);
    }

    @Test
    void wrongReplyTypeToCancelledRequestStillFailsClosed() throws Exception {
        server.onFrame(f -> {
            vertx.setTimer(200, id -> server.push(server.frame("RODS_VERSION", 0)));
            return List.of();
        });
        conn = server.connectRaw();

        var first = conn.request(1, intPi(1), Buffer.buffer())
                .ifNoItem().after(Duration.ofMillis(50)).fail()
                .subscribeAsCompletionStage();
        var queued = request(2);

        assertThat(failureOf(first)).isInstanceOf(TimeoutException.class);
        assertThat(failureOf(queued)).isInstanceOf(IrodsConnectionException.class);
        assertThat(conn.isUsable()).isFalse();
        Thread.sleep(100);
        assertThat(server.received()).hasSize(1);
    }
}
