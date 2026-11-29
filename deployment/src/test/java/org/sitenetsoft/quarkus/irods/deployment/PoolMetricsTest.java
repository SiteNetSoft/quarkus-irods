package org.sitenetsoft.quarkus.irods.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.sitenetsoft.quarkus.irods.client.IrodsClient;

import io.quarkus.test.QuarkusUnitTest;
import io.restassured.RestAssured;

/** Pool metrics reach Prometheus. Uses the Dev Service server (container, heavy). */
class PoolMetricsTest {

    @RegisterExtension
    static final QuarkusUnitTest app = new QuarkusUnitTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.irods.devservices.enabled", "true");

    @Inject
    IrodsClient client;

    @Test
    void metricsListPoolCounters() {
        assertThat(client.exists("/tempZone/home/rods").await().indefinitely()).isTrue();
        String metrics = RestAssured.get("/q/metrics").then().statusCode(200).extract().asString();
        assertThat(metrics).contains("irods_pool_acquisitions_total", "irods_pool_timeouts_total",
                "irods_pool_active", "irods_pool_idle", "irods_pool_waiters");
    }
}
