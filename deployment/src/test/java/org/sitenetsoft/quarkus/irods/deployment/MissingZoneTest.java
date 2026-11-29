package org.sitenetsoft.quarkus.irods.deployment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.sitenetsoft.quarkus.irods.client.IrodsClient;

import io.quarkus.test.QuarkusUnitTest;

/** Boot succeeds without a zone; the first call on the client fails with a clear message. */
class MissingZoneTest {

    @RegisterExtension
    static final QuarkusUnitTest app = new QuarkusUnitTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.irods.devservices.enabled", "false");

    @Inject
    IrodsClient client;

    @Test
    void firstCallFailsNamingTheKey() {
        assertThat(client).isNotNull();
        assertThatThrownBy(() -> client.stat("/x"))
                .hasStackTraceContaining("quarkus.irods.zone is required");
    }
}
