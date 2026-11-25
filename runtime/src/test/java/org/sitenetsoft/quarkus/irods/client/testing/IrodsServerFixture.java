package org.sitenetsoft.quarkus.irods.client.testing;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.sitenetsoft.quarkus.irods.client.AuthScheme;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials.Password;
import org.sitenetsoft.quarkus.irods.client.Negotiation;
import org.sitenetsoft.quarkus.irods.client.auth.AuthFlow;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.Handshake;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import io.vertx.core.Vertx;

/**
 * JUnit extension behind {@link RealServer}: one iRODS dev container per test JVM, started by the
 * first test class that needs it and stopped when the JVM exits.
 * <p>
 * The image comes from system property {@value #IMAGE_PROPERTY} (default {@value #DEFAULT_IMAGE})
 * and must exist locally (devservices-image/build.sh); it is never pulled. The image's first-boot
 * setup starts and stops a temporary server (which already accepts logins, but before altResc
 * exists), so the fixture first waits for the image's {@value #READY_LOG_LINE} log line, printed
 * right before the final server starts, and then for a native login as rods to succeed.
 */
public final class IrodsServerFixture implements BeforeAllCallback {

    public static final String IMAGE_PROPERTY = "irods.test.image";
    public static final String DEFAULT_IMAGE = "ghcr.io/sitenetsoft/quarkus-irods-dev:5.1.0";

    /** Printed by the dev images' entrypoint.sh right before it execs the final server. */
    public static final String READY_LOG_LINE = "quarkus-irods-dev: starting final server";

    private static final int IRODS_PORT = 1247;
    private static final String ZONE = "tempZone";
    private static final String ADMIN_USER = "rods";
    private static final String ADMIN_PASSWORD = "rods";
    private static final Duration READY_TIMEOUT = Duration.ofSeconds(180);
    private static final Duration RETRY_INTERVAL = Duration.ofSeconds(1);
    private static final Duration ATTEMPT_TIMEOUT = Duration.ofSeconds(10);

    /** The one container of this JVM; null until the first {@link RealServer} class starts. */
    private static GenericContainer<?> container;

    @Override
    public void beforeAll(ExtensionContext context) {
        start();
    }

    /** Options for the container: mapped host and port, tempZone, rods, plain TCP. */
    public static IrodsClientOptions.Builder options() {
        GenericContainer<?> c = running();
        return IrodsClientOptions.builder()
                .host(c.getHost())
                .port(c.getMappedPort(IRODS_PORT))
                .zone(ZONE)
                .username(ADMIN_USER)
                // The dev images use client_server_policy CS_NEG_REFUSE.
                .negotiation(Negotiation.REFUSE);
    }

    /** The admin's password credentials (rods/rods). */
    public static IrodsCredentials credentials() {
        return new Password(ADMIN_PASSWORD);
    }

    /**
     * Start of the server's release version, from the image tag: "rods5.1" for "...:5.1.0",
     * "rods4.3" for "...:4.3.5". Lets one test run unchanged against both images.
     */
    public static String releasePrefix() {
        String image = image();
        String tag = image.substring(image.lastIndexOf(':') + 1);
        String[] parts = tag.split("\\.");
        if (parts.length < 2) {
            throw new IllegalStateException("Image tag is not an iRODS version (x.y.z): " + image);
        }
        return "rods" + parts[0] + "." + parts[1];
    }

    private static String image() {
        return System.getProperty(IMAGE_PROPERTY, DEFAULT_IMAGE);
    }

    private static synchronized GenericContainer<?> running() {
        if (container == null) {
            throw new IllegalStateException("No iRODS container: annotate the test class with @RealServer");
        }
        return container;
    }

    private static synchronized void start() {
        if (container != null) {
            return;
        }
        GenericContainer<?> c = new GenericContainer<>(DockerImageName.parse(image()))
                .withExposedPorts(IRODS_PORT)
                // Local images only: they are built by devservices-image/build.sh, never pulled.
                .withImagePullPolicy(name -> false)
                // Only the final server: the temporary first-boot one never prints this line.
                .waitingFor(Wait.forLogMessage(".*" + READY_LOG_LINE + ".*\\n", 1)
                        .withStartupTimeout(READY_TIMEOUT));
        c.start();
        // Ryuk (Testcontainers' reaper) is disabled under podman, so stop the container ourselves.
        Runtime.getRuntime().addShutdownHook(new Thread(c::stop, "irods-test-container-stop"));
        container = c;
        try {
            awaitLogin();
        } catch (RuntimeException e) {
            container = null;
            c.stop();
            throw e;
        }
    }

    /** Retries handshake plus native login every second until one succeeds or time runs out. */
    private static void awaitLogin() {
        Vertx vertx = Vertx.vertx();
        try {
            IrodsClientOptions o = options().build();
            Instant deadline = Instant.now().plus(READY_TIMEOUT);
            Throwable last = null;
            while (Instant.now().isBefore(deadline)) {
                try {
                    login(vertx, o);
                    return;
                } catch (RuntimeException e) {
                    last = e;
                }
                sleep(RETRY_INTERVAL);
            }
            throw new IllegalStateException("iRODS in " + image() + " did not accept a native login within "
                    + READY_TIMEOUT + "; container log:\n" + container.getLogs(), last);
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().orTimeout(5, TimeUnit.SECONDS).join();
        }
    }

    private static void login(Vertx vertx, IrodsClientOptions o) {
        IrodsConnection conn = Handshake.connect(vertx, o, new PiCodec()).await().atMost(ATTEMPT_TIMEOUT);
        try {
            AuthFlow.authenticate(conn, AuthScheme.NATIVE, credentials(), o).await().atMost(ATTEMPT_TIMEOUT);
        } finally {
            conn.disconnect().await().atMost(ATTEMPT_TIMEOUT);
        }
    }

    private static void sleep(Duration d) {
        try {
            Thread.sleep(d.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for iRODS", e);
        }
    }
}
