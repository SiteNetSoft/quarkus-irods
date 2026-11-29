package org.sitenetsoft.quarkus.irods.deployment;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

import java.net.ServerSocket;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusUnitTest;
import io.restassured.RestAssured;

/** A closed port gives DOWN with an error message, quickly and without leaking the password. */
class ReadinessDownTest {

    /** A port nothing listens on: bind to port 0, read it, close it. */
    static final int CLOSED_PORT = closedPort();

    @RegisterExtension
    static final QuarkusUnitTest app = new QuarkusUnitTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.irods.devservices.enabled", "false")
            .overrideConfigKey("quarkus.irods.host", "localhost")
            .overrideConfigKey("quarkus.irods.port", Integer.toString(closedPort()))
            .overrideConfigKey("quarkus.irods.zone", "tempZone")
            .overrideConfigKey("quarkus.irods.username", "rods")
            .overrideConfigKey("quarkus.irods.password", "s3cret-pw-xyz")
            .overrideConfigKey("quarkus.irods.negotiation", "refuse");

    static int closedPort() {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void downWithinSixSecondsAndNoPassword() {
        long start = System.nanoTime();
        String body = RestAssured.get("/q/health/ready").then().statusCode(503)
                .body("checks.find { it.name == 'irods' }.status", equalTo("DOWN"))
                .body("checks.find { it.name == 'irods' }.data.error", containsString("Irods"))
                .extract().asString();
        org.assertj.core.api.Assertions.assertThat(java.time.Duration.ofNanos(System.nanoTime() - start))
                .isLessThan(java.time.Duration.ofSeconds(6));
        org.hamcrest.MatcherAssert.assertThat(body, not(containsString("s3cret-pw-xyz")));
    }
}
