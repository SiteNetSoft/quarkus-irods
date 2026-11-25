package org.sitenetsoft.quarkus.irods.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import jakarta.inject.Inject;

import org.eclipse.microprofile.config.ConfigProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.sitenetsoft.quarkus.irods.client.IrodsClient;

import io.quarkus.test.QuarkusUnitTest;

/**
 * With no quarkus.irods.host the Dev Service starts the local dev image (devservices-image/build.sh 5.1.0)
 * and points the client at it. Needs a container runtime: run with
 * DOCKER_HOST=unix:///run/user/1000/podman/podman.sock TESTCONTAINERS_RYUK_DISABLED=true.
 */
class DevServicesTest {

    /**
     * Captures what the Dev Service logs. QuarkusUnitTest loads this class twice (JUnit's loader and the
     * application loader) and the Dev Service starts between the two, so the list lives in a system
     * property object that both copies see. The handler is added once, before the app starts.
     */
    @SuppressWarnings("unchecked")
    static final List<LogRecord> RECORDS = (List<LogRecord>) System.getProperties()
            .computeIfAbsent("irods.devservices.test.records", k -> {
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
            // No host, no zone, no credentials: the Dev Service injects them.
            .overrideConfigKey("quarkus.irods.devservices.enabled", "true");

    @Inject
    IrodsClient client;

    @Test
    void clientTalksToTheDevServiceServer() {
        assertThat(client.exists("/tempZone/home/rods").await().indefinitely()).isTrue();
    }

    @Test
    void negotiationWarningIsLoggedOnceAndNoSecretIsLogged() {
        // Message plus parameters, formatted the way a log line would show them.
        List<String> lines = RECORDS.stream()
                .map(r -> new java.util.logging.SimpleFormatter().formatMessage(r)).toList();
        assertThat(lines).as("captured Dev Service log lines").isNotEmpty();
        assertThat(lines).filteredOn(l -> l.contains("client-server negotiation set to 'refuse'")).hasSize(1);
        // The dev password is "rods", the same as the user name: no line may mention it at all.
        assertThat(lines).noneMatch(l -> l.contains("rods") || l.toLowerCase().contains("password"));
    }

    @Test
    void negotiationIsRefuse() {
        assertThat(ConfigProvider.getConfig().getValue("quarkus.irods.negotiation", String.class))
                .isEqualTo("refuse");
    }
}
