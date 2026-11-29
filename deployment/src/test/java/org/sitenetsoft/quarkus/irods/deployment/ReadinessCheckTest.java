package org.sitenetsoft.quarkus.irods.deployment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.emptyOrNullString;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.sitenetsoft.quarkus.irods.client.IrodsClient;
import org.sitenetsoft.quarkus.irods.runtime.devui.IrodsJsonRpcService;

import io.quarkus.test.QuarkusUnitTest;
import io.restassured.RestAssured;

/**
 * Readiness UP against the Dev Service server (needs a container runtime: run with
 * DOCKER_HOST=unix:///run/user/1000/podman/podman.sock TESTCONTAINERS_RYUK_DISABLED=true).
 */
class ReadinessCheckTest {

    @RegisterExtension
    static final QuarkusUnitTest app = new QuarkusUnitTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.irods.devservices.enabled", "true");

    @Inject
    IrodsClient client;

    @Test
    void readyIsUpWithZoneAndServer() {
        RestAssured.get("/q/health/ready").then().statusCode(200)
                .body("checks.find { it.name == 'irods' }.status", equalTo("UP"))
                .body("checks.find { it.name == 'irods' }.data.zone", equalTo("tempZone"))
                .body("checks.find { it.name == 'irods' }.data.server", not(emptyOrNullString()));
    }

    @Test
    void devUiInfoDescribesTheConnectedServer() {
        IrodsJsonRpcService service = new IrodsJsonRpcService();
        service.setClient(client);
        service.info().await().indefinitely();
        // The pool publishes its stats snapshot a moment after the lease; the second call sees the first.
        IrodsJsonRpcService.Info info = service.info().await().indefinitely();
        assertThat(info.connected()).isTrue();
        assertThat(info.zone()).isEqualTo("tempZone");
        assertThat(info.relVersion()).startsWith("rods");
        assertThat(info.secure()).isFalse(); // the Dev Service refuses TLS
        assertThat(info.pool().acquisitions()).isGreaterThan(0);
        assertThat(info.error()).isNull();
    }
}
