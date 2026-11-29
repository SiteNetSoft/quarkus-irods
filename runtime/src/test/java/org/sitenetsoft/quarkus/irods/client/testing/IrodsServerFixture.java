package org.sitenetsoft.quarkus.irods.client.testing;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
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
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import io.vertx.core.Vertx;
import io.vertx.core.net.PemTrustOptions;
import io.vertx.core.net.SelfSignedCertificate;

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

    /** Second container of this JVM: the same image started with TLS; null until a test asks for it. */
    private static GenericContainer<?> tlsContainer;
    /** The certificate the TLS container presents; the client trusts exactly this one. */
    private static Path tlsCert;

    @Override
    public void beforeAll(ExtensionContext context) {
        start();
    }

    /** Options for the container: mapped host and port, tempZone, rods, plain TCP. */
    public static IrodsClientOptions.Builder options() {
        return plainOptions(running());
    }

    /**
     * Options for the TLS variant: the same image started with IRODS_TLS_CERT/IRODS_TLS_KEY (server
     * policy CS_NEG_REQUIRE). Starts that second container on first use. The client requires TLS and
     * trusts only the generated certificate; the host name is not checked (the certificate is pinned).
     */
    public static synchronized IrodsClientOptions.Builder tlsOptions() {
        running(); // @RealServer is still needed: it checks the images and the container runtime.
        if (tlsContainer == null) {
            startTls();
        }
        return plainOptions(tlsContainer)
                .negotiation(Negotiation.REQUIRE)
                .trustOptions(new PemTrustOptions().addCertPath(tlsCert.toString()))
                .verifyHostname(false);
    }

    private static IrodsClientOptions.Builder plainOptions(GenericContainer<?> c) {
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
        GenericContainer<?> c = newContainer();
        c.start();
        // Ryuk (Testcontainers' reaper) is disabled under podman, so stop the container ourselves.
        Runtime.getRuntime().addShutdownHook(new Thread(c::stop, "irods-test-container-stop"));
        container = c;
        try {
            awaitLogin(c, options().build());
        } catch (RuntimeException e) {
            container = null;
            c.stop();
            throw e;
        }
    }

    private static GenericContainer<?> newContainer() {
        return new GenericContainer<>(DockerImageName.parse(image()))
                .withExposedPorts(IRODS_PORT)
                // Local images only: they are built by devservices-image/build.sh, never pulled.
                .withImagePullPolicy(name -> false)
                // Only the final server: the temporary first-boot one never prints this line.
                .waitingFor(Wait.forLogMessage(".*" + READY_LOG_LINE + ".*\\n", 1)
                        .withStartupTimeout(READY_TIMEOUT));
    }

    /** Starts the TLS container: certificate for localhost under build/, mounted read-only. */
    private static void startTls() {
        Path dir = Path.of("build", "irods-test-tls").toAbsolutePath();
        SelfSignedCertificate cert = SelfSignedCertificate.create("localhost");
        try {
            Files.createDirectories(dir);
            // Vert.x writes its files to the system temp dir: keep copies under build/ only.
            tlsCert = Files.copy(Path.of(cert.certificatePath()), dir.resolve("server.crt"),
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            Path key = Files.copy(Path.of(cert.privateKeyPath()), dir.resolve("server.key"),
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            Files.setPosixFilePermissions(key, PosixFilePermissions.fromString("rw-------"));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            cert.delete();
        }
        GenericContainer<?> c = newContainer()
                .withFileSystemBind(dir.toString(), "/irods-tls", BindMode.READ_ONLY)
                .withEnv("IRODS_TLS_CERT", "/irods-tls/server.crt")
                .withEnv("IRODS_TLS_KEY", "/irods-tls/server.key");
        c.start();
        Runtime.getRuntime().addShutdownHook(new Thread(c::stop, "irods-test-tls-container-stop"));
        tlsContainer = c;
        try {
            awaitLogin(c, plainOptions(c).negotiation(Negotiation.REQUIRE)
                    .trustOptions(new PemTrustOptions().addCertPath(tlsCert.toString()))
                    .verifyHostname(false).build());
        } catch (RuntimeException e) {
            tlsContainer = null;
            c.stop();
            throw e;
        }
    }

    /** Retries handshake plus native login every second until one succeeds or time runs out. */
    private static void awaitLogin(GenericContainer<?> c, IrodsClientOptions o) {
        Vertx vertx = Vertx.vertx();
        try {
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
                    + READY_TIMEOUT + "; container log:\n" + c.getLogs(), last);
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
