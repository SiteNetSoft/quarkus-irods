package org.sitenetsoft.quarkus.irods.deployment.devservices;

import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

import org.sitenetsoft.quarkus.irods.client.AuthScheme;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials;
import org.sitenetsoft.quarkus.irods.client.Negotiation;
import org.sitenetsoft.quarkus.irods.client.auth.AuthFlow;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.Handshake;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;
import org.testcontainers.containers.ContainerLaunchException;
import org.testcontainers.containers.wait.strategy.AbstractWaitStrategy;

import io.vertx.core.Vertx;
import io.vertx.core.net.PemTrustOptions;

/**
 * Declares the iRODS dev container ready in two steps.
 * <ol>
 * <li>The marker file the image writes right before it execs the final server must exist.
 * The image's first boot starts a temporary server that already accepts logins, so a login alone
 * is too early. A log line is no safe signal either: a reused or restarted container keeps the
 * lines of earlier boots. The marker is cleared at every entrypoint start.</li>
 * <li>A handshake plus a native login must succeed. It is retried every second.</li>
 * </ol>
 * Both steps share one startup timeout (180 s by default).
 * The probe is static ({@link #awaitReady}) so the Dev Service can also run it against a reused container.
 */
final class IrodsReadyWaitStrategy extends AbstractWaitStrategy {

    /** Written by the image's entrypoint.sh right before it execs the final server. */
    static final String MARKER = "/var/lib/irods/final-server-started";

    private static final Duration RETRY_INTERVAL = Duration.ofSeconds(1);
    private static final Duration ATTEMPT_TIMEOUT = Duration.ofSeconds(10);

    /** Tells whether the marker file exists in a container. Throws if the container cannot be asked yet. */
    @FunctionalInterface
    interface MarkerCheck {
        boolean markerExists() throws Exception;
    }

    private final String zone;
    private final String username;
    private final String password;
    private final Path trustCert;

    /** @param trustCert the server certificate the probe trusts when the server requires TLS; null = plain TCP */
    IrodsReadyWaitStrategy(String zone, String username, String password, Path trustCert) {
        this.zone = zone;
        this.username = username;
        this.password = password;
        this.trustCert = trustCert;
    }

    @Override
    protected void waitUntilReady() {
        awaitReady(() -> waitStrategyTarget.execInContainer("test", "-f", MARKER).getExitCode() == 0,
                waitStrategyTarget.getHost(), waitStrategyTarget.getMappedPort(IrodsContainer.IRODS_PORT), zone,
                username, password, trustCert, startupTimeout);
    }

    /**
     * Waits until the marker exists, then until a native login works. Both steps share {@code timeout}.
     * Fails with {@link ContainerLaunchException}; the message never contains the password.
     *
     * @param trustCert the PEM certificate the server presents when it requires TLS (the probe then
     *        negotiates TLS and trusts only that certificate); null = plain TCP
     */
    static void awaitReady(MarkerCheck marker, String host, int port, String zone, String username,
            String password, Path trustCert, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        awaitMarker(marker, deadline, timeout);
        awaitLogin(host, port, zone, username, password, trustCert, deadline, timeout);
    }

    /** Step 1: poll for the marker file inside the container. */
    private static void awaitMarker(MarkerCheck marker, long deadline, Duration timeout) {
        Exception last = null;
        while (System.nanoTime() < deadline) {
            try {
                if (marker.markerExists()) {
                    return;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ContainerLaunchException("Interrupted while waiting for iRODS", e);
            } catch (Exception e) {
                // The container may not accept exec yet: remember why and try again.
                last = e;
            }
            sleep();
        }
        throw new ContainerLaunchException("iRODS did not start its final server within " + timeout, last);
    }

    /** Step 2: handshake plus native login until one succeeds. */
    private static void awaitLogin(String host, int port, String zone, String username, String password,
            Path trustCert, long deadline, Duration timeout) {
        Vertx vertx = Vertx.vertx();
        try {
            IrodsClientOptions.Builder b = IrodsClientOptions.builder()
                    .host(host)
                    .port(port)
                    .zone(zone)
                    .username(username);
            if (trustCert == null) {
                // The dev image runs with client_server_policy CS_NEG_REFUSE, so plain TCP.
                b.negotiation(Negotiation.REFUSE);
            } else {
                // TLS image (CS_NEG_REQUIRE): trust only the generated certificate. The host name is
                // not checked here; the pinned certificate already identifies the server.
                b.negotiation(Negotiation.REQUIRE)
                        .trustOptions(new PemTrustOptions().addCertPath(trustCert.toString()))
                        .verifyHostname(false);
            }
            IrodsClientOptions o = b.build();
            Throwable last = null;
            while (System.nanoTime() < deadline) {
                try {
                    login(vertx, o, password);
                    return;
                } catch (RuntimeException e) {
                    last = e;
                }
                sleep();
            }
            // The message names the zone and user only, never the password.
            throw new ContainerLaunchException("iRODS did not accept a native login for " + username + "#" + zone
                    + " within " + timeout, last);
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().orTimeout(5, TimeUnit.SECONDS).join();
        }
    }

    private static void login(Vertx vertx, IrodsClientOptions o, String password) {
        IrodsConnection conn = Handshake.connect(vertx, o, new PiCodec()).await().atMost(ATTEMPT_TIMEOUT);
        try {
            AuthFlow.authenticate(conn, AuthScheme.NATIVE, new IrodsCredentials.Password(password), o)
                    .await().atMost(ATTEMPT_TIMEOUT);
        } finally {
            conn.disconnect().await().atMost(ATTEMPT_TIMEOUT);
        }
    }

    private static void sleep() {
        try {
            Thread.sleep(RETRY_INTERVAL.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ContainerLaunchException("Interrupted while waiting for iRODS", e);
        }
    }
}
