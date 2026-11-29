package org.sitenetsoft.quarkus.irods.deployment;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusUnitTest;
import io.restassured.RestAssured;

/** A missing zone (the producer throws IllegalStateException) is DOWN, not a 500. */
class MissingZoneReadinessTest {

    @RegisterExtension
    static final QuarkusUnitTest app = new QuarkusUnitTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.irods.devservices.enabled", "false");

    @Test
    void downNamingTheKey() {
        RestAssured.get("/q/health/ready").then().statusCode(503)
                .body("checks.find { it.name == 'irods' }.status", equalTo("DOWN"))
                .body("checks.find { it.name == 'irods' }.data.error", containsString("quarkus.irods.zone"));
    }
}
