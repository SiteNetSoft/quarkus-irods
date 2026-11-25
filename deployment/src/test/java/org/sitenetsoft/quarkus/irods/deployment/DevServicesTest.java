package org.sitenetsoft.quarkus.irods.deployment;

import static org.assertj.core.api.Assertions.assertThat;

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
    void negotiationIsRefuse() {
        assertThat(ConfigProvider.getConfig().getValue("quarkus.irods.negotiation", String.class))
                .isEqualTo("refuse");
    }
}
