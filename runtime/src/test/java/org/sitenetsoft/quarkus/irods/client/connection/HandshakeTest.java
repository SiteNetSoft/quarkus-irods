package org.sitenetsoft.quarkus.irods.client.connection;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.irods.irods4j.low_level.protocol.packing_instructions.CS_NEG_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.StartupPack_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.Version_PI;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.IrodsConnectionException;
import org.sitenetsoft.quarkus.irods.client.Negotiation;
import org.sitenetsoft.quarkus.irods.client.codec.IrodsFrame;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.testing.FakeIrodsServer;

import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.SelfSignedCertificate;

class HandshakeTest {

    private static Vertx vertx;
    private final PiCodec codec = new PiCodec();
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

    @AfterEach
    void stop() throws Exception {
        if (conn != null) {
            conn.disconnect().subscribeAsCompletionStage().get(5, TimeUnit.SECONDS);
        }
        server.close();
    }

    private IrodsClientOptions.Builder options(Negotiation negotiation) {
        return IrodsClientOptions.builder().host("localhost").port(server.port())
                .zone("tempZone").username("alice").negotiation(negotiation);
    }

    private CompletableFuture<IrodsConnection> connect(IrodsClientOptions o) {
        return Handshake.connect(vertx, o, codec).subscribeAsCompletionStage();
    }

    private static CS_NEG_PI csNeg(int status, String result) {
        var pi = new CS_NEG_PI();
        pi.status = status;
        pi.result = result;
        return pi;
    }

    private static Version_PI version(String relVersion) {
        var pi = new Version_PI();
        pi.relVersion = relVersion;
        pi.apiVersion = "d";
        return pi;
    }

    private static Throwable failureOf(CompletableFuture<?> f) {
        try {
            f.get(10, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (Exception e) {
            throw new AssertionError("expected the future to fail, got " + e);
        }
        throw new AssertionError("expected the future to fail, but it succeeded");
    }

    private static void assertCode(Throwable t, int code, String codeName) {
        assertThat(t).isInstanceOf(IrodsConnectionException.class);
        assertThat(((IrodsConnectionException) t).code()).isEqualTo(code);
        assertThat(((IrodsConnectionException) t).codeName()).isEqualTo(codeName);
    }

    /** The fake answers RODS_CONNECT with {@code serverPolicy} and RODS_CS_NEG_T with Version_PI. */
    private void scriptNegotiation(String serverPolicy, List<Buffer> afterVersion) {
        server.onFrame(f -> switch (f.header().type) {
            case "RODS_CONNECT" -> List.of(server.message("RODS_CS_NEG_T", 0, csNeg(1, serverPolicy)));
            case "RODS_CS_NEG_T" -> {
                var out = new ArrayList<Buffer>();
                out.add(server.message("RODS_VERSION", 0, version("rods5.1.0")));
                out.addAll(afterVersion);
                yield out;
            }
            default -> List.of();
        });
    }

    @Test
    void sendsStartupPackWithNegotiationOption() throws Exception {
        server = FakeIrodsServer.start(vertx);
        scriptNegotiation("CS_NEG_REFUSE", List.of());

        conn = connect(options(Negotiation.REFUSE).build()).get(10, TimeUnit.SECONDS);

        IrodsFrame first = server.received().get(0);
        assertThat(first.header().type).isEqualTo("RODS_CONNECT");
        StartupPack_PI sp = codec.fromXml(first.body(), StartupPack_PI.class);
        assertThat(sp.option).isEqualTo("quarkus-irodsrequest_server_negotiation");
        assertThat(sp.irodsProt).isEqualTo(1);
        assertThat(sp.relVersion).isEqualTo("rods4.3.2");
        assertThat(sp.apiVersion).isEqualTo("d");
        assertThat(sp.clientUser).isEqualTo("alice");
        assertThat(sp.clientRcatZone).isEqualTo("tempZone");
        assertThat(sp.proxyUser).isEqualTo("alice");
        assertThat(sp.proxyRcatZone).isEqualTo("tempZone");

        IrodsFrame second = server.received().get(1);
        assertThat(second.header().type).isEqualTo("RODS_CS_NEG_T");
        CS_NEG_PI sent = codec.fromXml(second.body(), CS_NEG_PI.class);
        assertThat(sent.status).isEqualTo(1);
        assertThat(sent.result).isEqualTo("cs_neg_result_kw=CS_NEG_USE_TCP;");

        assertThat(conn.info().relVersion()).isEqualTo("rods5.1.0");
        assertThat(conn.info().apiVersion()).isEqualTo("d");
        assertThat(conn.info().secure()).isFalse();
        assertThat(conn.info().clientUser()).isEqualTo("alice");
        assertThat(conn.info().proxyZone()).isEqualTo("tempZone");
        assertThat(conn.info().loggedIn()).isFalse();
        assertThat(conn.isUsable()).isTrue();
    }

    @Test
    void failureResultFailsWithConnectionException() {
        server = FakeIrodsServer.start(vertx);
        scriptNegotiation("CS_NEG_REQUIRE", List.of());

        Throwable t = failureOf(connect(options(Negotiation.REFUSE).build()));

        assertCode(t, IRODSErrorCodes.CLIENT_NEGOTIATION_ERROR, "CLIENT_NEGOTIATION_ERROR");
        // Like iRODS clients, we tell the server the negotiation failed, then hang up.
        assertThat(server.awaitClientClosed()).isTrue();
        IrodsFrame sent = server.received().get(1);
        assertThat(sent.header().type).isEqualTo("RODS_CS_NEG_T");
        assertThat(codec.fromXml(sent.body(), CS_NEG_PI.class).result).isEqualTo("cs_neg_result_kw=CS_NEG_FAILURE;");
    }

    @Test
    void serverNegotiationErrorStatusFails() {
        server = FakeIrodsServer.start(vertx);
        server.onFrame(f -> List.of(server.message("RODS_CS_NEG_T", 0, csNeg(0, "CS_NEG_REQUIRE"))));

        Throwable t = failureOf(connect(options(Negotiation.REQUIRE).build()));

        assertCode(t, IRODSErrorCodes.CLIENT_NEGOTIATION_ERROR, "CLIENT_NEGOTIATION_ERROR");
        assertThat(server.awaitClientClosed()).isTrue();
    }

    @Test
    void serverSkippingNegotiationFailsWhenTlsRequired() {
        server = FakeIrodsServer.start(vertx);
        // An old or differently configured server answers RODS_CONNECT with Version_PI directly.
        server.onFrame(f -> List.of(server.message("RODS_VERSION", 0, version("rods4.2.0"))));

        Throwable t = failureOf(connect(options(Negotiation.REQUIRE).build()));

        assertCode(t, IRODSErrorCodes.CLIENT_NEGOTIATION_ERROR, "CLIENT_NEGOTIATION_ERROR");
        assertThat(server.awaitClientClosed()).isTrue();
    }

    @Test
    void serverSkippingNegotiationIsPlainTcpWhenTlsNotRequired() throws Exception {
        server = FakeIrodsServer.start(vertx);
        server.onFrame(f -> List.of(server.message("RODS_VERSION", 0, version("rods4.2.0"))));

        conn = connect(options(Negotiation.DONT_CARE).build()).get(10, TimeUnit.SECONDS);

        assertThat(server.received()).hasSize(1);
        assertThat(conn.info().relVersion()).isEqualTo("rods4.2.0");
        assertThat(conn.info().secure()).isFalse();
    }

    @Test
    void cancelledHandshakeClosesSocket() {
        server = FakeIrodsServer.start(vertx);
        // The fake never answers RODS_CONNECT, so the handshake waits until the caller gives up.
        var subscription = Handshake.connect(vertx, options(Negotiation.REQUIRE).build(), codec)
                .subscribe().with(c -> conn = c, e -> { });
        server.awaitReceived(1);

        subscription.cancel();

        assertThat(server.awaitClientClosed()).isTrue();
    }

    @Test
    void tlsUpgradeSendsEncryptionSettingsThenSharedSecret() throws Exception {
        SelfSignedCertificate cert = SelfSignedCertificate.create("localhost");
        server = FakeIrodsServer.startTls(vertx, cert);
        scriptNegotiation("CS_NEG_REQUIRE", List.of(FakeIrodsServer.UPGRADE_TO_TLS));

        conn = connect(options(Negotiation.REQUIRE).trustOptions(cert.trustOptions()).build())
                .get(10, TimeUnit.SECONDS);

        assertThat(conn.info().secure()).isTrue();
        assertThat(conn.info().relVersion()).isEqualTo("rods5.1.0");
        List<IrodsFrame> received = server.awaitReceived(4);
        assertThat(codec.fromXml(received.get(1).body(), CS_NEG_PI.class).result)
                .isEqualTo("cs_neg_result_kw=CS_NEG_USE_SSL;");
        // Both arrived after the server switched to TLS, so they travelled encrypted.
        var settings = received.get(2).header();
        assertThat(settings.type).isEqualTo("AES-256-CBC");
        assertThat(settings.msgLen).isEqualTo(32);
        assertThat(settings.errorLen).isEqualTo(8);
        assertThat(settings.bsLen).isEqualTo(16);
        IrodsFrame secret = received.get(3);
        assertThat(secret.header().type).isEqualTo("SHARED_SECRET");
        assertThat(secret.body().length()).isEqualTo(32);
        assertThat(secret.body().getBytes()).isNotEqualTo(new byte[32]);
        assertThat(conn.isUsable()).isTrue();
    }

    @Test
    void tlsHostnameMismatchFails() {
        SelfSignedCertificate cert = SelfSignedCertificate.create("other.example");
        server = FakeIrodsServer.startTls(vertx, cert);
        scriptNegotiation("CS_NEG_REQUIRE", List.of(FakeIrodsServer.UPGRADE_TO_TLS));

        // The certificate is trusted, only its name is wrong: hostname verification must catch it.
        Throwable t = failureOf(connect(options(Negotiation.REQUIRE).trustOptions(cert.trustOptions())
                .verifyHostname(true).build()));

        assertCode(t, IRODSErrorCodes.SSL_HANDSHAKE_ERROR, "SSL_HANDSHAKE_ERROR");
        assertThat(server.awaitClientClosed()).isTrue();
    }

    @Test
    void tlsHostnameMismatchIsAcceptedWhenVerificationIsOff() throws Exception {
        SelfSignedCertificate cert = SelfSignedCertificate.create("other.example");
        server = FakeIrodsServer.startTls(vertx, cert);
        scriptNegotiation("CS_NEG_REQUIRE", List.of(FakeIrodsServer.UPGRADE_TO_TLS));

        conn = connect(options(Negotiation.REQUIRE).trustOptions(cert.trustOptions())
                .verifyHostname(false).build()).get(10, TimeUnit.SECONDS);

        assertThat(conn.info().secure()).isTrue();
    }
}
