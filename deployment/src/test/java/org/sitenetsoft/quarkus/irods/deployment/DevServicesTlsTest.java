package org.sitenetsoft.quarkus.irods.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import jakarta.inject.Inject;

import org.eclipse.microprofile.config.ConfigProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.sitenetsoft.quarkus.irods.client.AuthScheme;
import org.sitenetsoft.quarkus.irods.client.IrodsClient;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials.Password;
import org.sitenetsoft.quarkus.irods.client.auth.AuthFlow;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.Handshake;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;

import io.quarkus.test.QuarkusUnitTest;
import io.vertx.core.Vertx;

/**
 * With quarkus.irods.devservices.tls=true the Dev Service starts the image with a generated
 * certificate and the client talks TLS. Needs a container runtime and the local dev image
 * (devservices-image/build.sh 5.1.0): run with
 * DOCKER_HOST=unix:///run/user/1000/podman/podman.sock TESTCONTAINERS_RYUK_DISABLED=true.
 */
class DevServicesTlsTest {

    /** Captures the Dev Service's log lines; see DevServicesTest for why the list lives in a system property. */
    @SuppressWarnings("unchecked")
    static final List<LogRecord> RECORDS = (List<LogRecord>) System.getProperties()
            .computeIfAbsent("irods.devservices.tls.test.records", k -> {
                List<LogRecord> list = new CopyOnWriteArrayList<>();
                Handler capture = new Handler() {
                    @Override
                    public void publish(LogRecord r) {
                        list.add(r);
                    }

                    @Override
                    public void flush() {
                    }

                    @Override
                    public void close() {
                    }
                };
                Logger.getLogger("org.sitenetsoft.quarkus.irods.deployment.devservices").addHandler(capture);
                return list;
            });

    @RegisterExtension
    static final QuarkusUnitTest app = new QuarkusUnitTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.irods.devservices.enabled", "true")
            .overrideConfigKey("quarkus.irods.devservices.tls", "true")
            // Not shared: this container requires TLS, the one other tests share does not.
            .overrideConfigKey("quarkus.irods.devservices.shared", "false")
            .overrideConfigKey("quarkus.irods.devservices.service-name", "irods-tls");

    @Inject
    IrodsClient client;

    @Test
    void connectionIsSecure() {
        assertThat(client.exists("/tempZone/home/rods").await().indefinitely()).isTrue();
        assertThat(client.serverInfo().secure()).isTrue();
    }

    @Test
    void injectsRequireAndTheTlsRegistryName() {
        var config = ConfigProvider.getConfig();
        assertThat(config.getValue("quarkus.irods.negotiation", String.class)).isEqualTo("require");
        assertThat(config.getValue("quarkus.irods.tls-configuration-name", String.class))
                .isEqualTo("irods-devservices");
    }

    @Test
    void doesNotLogTheRefuseWarning() {
        List<String> lines = RECORDS.stream()
                .map(r -> new java.util.logging.SimpleFormatter().formatMessage(r)).toList();
        assertThat(lines).as("captured Dev Service log lines").isNotEmpty();
        assertThat(lines).noneMatch(l -> l.contains("negotiation set to 'refuse'"));
    }

    /**
     * pam_password refuses a connection that is not secure before it sends anything. Over TLS it
     * passes that gate. PAM itself is not configured in the image, so the login still fails, but not
     * with the client's "needs TLS" error.
     */
    @Test
    void pamPasswordPassesTheSecureGate() {
        IrodsClientOptions o = client.options();
        Vertx vertx = Vertx.vertx();
        try {
            IrodsConnection conn = Handshake.connect(vertx, o, new PiCodec()).await().atMost(Duration.ofSeconds(30));
            try {
                String message = "";
                try {
                    AuthFlow.authenticate(conn, AuthScheme.PAM_PASSWORD, new Password("rods"), o).await()
                            .atMost(Duration.ofSeconds(30));
                } catch (RuntimeException e) {
                    message = String.valueOf(e.getMessage());
                }
                assertThat(message).doesNotContain("needs TLS");
            } finally {
                conn.disconnect().await().atMost(Duration.ofSeconds(10));
            }
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }
}
