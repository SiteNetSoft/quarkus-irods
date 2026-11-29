package org.sitenetsoft.quarkus.irods.deployment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.sitenetsoft.quarkus.irods.client.IrodsClient;

import io.quarkus.test.QuarkusUnitTest;

/** An unknown tls-configuration-name does not stop boot; first use fails and names the key. */
class UnknownTlsNameTest {

    @RegisterExtension
    static final QuarkusUnitTest app = new QuarkusUnitTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.irods.devservices.enabled", "false")
            .overrideConfigKey("quarkus.irods.zone", "tempZone")
            .overrideConfigKey("quarkus.irods.tls-configuration-name", "nope");

    @Inject
    IrodsClient client;

    @Test
    void firstCallFails() {
        assertThat(client).isNotNull();
        assertThatThrownBy(() -> client.stat("/x"))
                .hasStackTraceContaining("quarkus.irods.tls-configuration-name");
    }
}
