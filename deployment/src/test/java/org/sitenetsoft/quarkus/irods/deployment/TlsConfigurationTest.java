package org.sitenetsoft.quarkus.irods.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.sitenetsoft.quarkus.irods.client.IrodsClient;

import io.quarkus.test.QuarkusUnitTest;

/** A named TLS registry entry supplies trust options and the hostname-verification switch. */
class TlsConfigurationTest {

    @RegisterExtension
    static final QuarkusUnitTest app = new QuarkusUnitTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.irods.devservices.enabled", "false")
            .overrideConfigKey("quarkus.irods.zone", "tempZone")
            .overrideConfigKey("quarkus.irods.tls-configuration-name", "irods-tls")
            .overrideConfigKey("quarkus.tls.irods-tls.trust-all", "true")
            .overrideConfigKey("quarkus.tls.irods-tls.hostname-verification-algorithm", "NONE");

    @Inject
    IrodsClient client;

    @Test
    void tlsOptionsAreMapped() {
        assertThat(client.options().trustOptions()).isNotNull();
        assertThat(client.options().verifyHostname()).isFalse();
    }
}
