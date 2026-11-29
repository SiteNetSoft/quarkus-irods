package org.sitenetsoft.quarkus.irods.deployment;

import static org.hamcrest.Matchers.hasSize;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusUnitTest;
import io.restassured.RestAssured;

/** quarkus.irods.health.enabled=false leaves the check out. */
class ReadinessDisabledTest {

    @RegisterExtension
    static final QuarkusUnitTest app = new QuarkusUnitTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.irods.devservices.enabled", "false")
            .overrideConfigKey("quarkus.irods.health.enabled", "false");

    @Test
    void noIrodsCheck() {
        RestAssured.get("/q/health/ready").then().statusCode(200)
                .body("checks.findAll { it.name == 'irods' }", hasSize(0));
    }
}
