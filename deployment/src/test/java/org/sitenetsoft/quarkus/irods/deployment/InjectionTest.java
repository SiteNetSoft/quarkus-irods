package org.sitenetsoft.quarkus.irods.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.sitenetsoft.quarkus.irods.client.AuthScheme;
import org.sitenetsoft.quarkus.irods.client.BlockingIrodsClient;
import org.sitenetsoft.quarkus.irods.client.IrodsAuthenticator;
import org.sitenetsoft.quarkus.irods.client.IrodsClient;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.Negotiation;
import org.sitenetsoft.quarkus.irods.runtime.ConfigAuthenticator;

import io.quarkus.test.QuarkusUnitTest;

/** The producer turns quarkus.irods.* into IrodsClientOptions; nothing connects at boot. */
class InjectionTest {

    @RegisterExtension
    static final QuarkusUnitTest app = new QuarkusUnitTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.irods.devservices.enabled", "false")
            .overrideConfigKey("quarkus.irods.zone", "tempZone")
            .overrideConfigKey("quarkus.irods.username", "rods")
            .overrideConfigKey("quarkus.irods.password", "secret-pw")
            .overrideConfigKey("quarkus.irods.auth-scheme", "pam_password")
            .overrideConfigKey("quarkus.irods.auth.allow-insecure-pam", "true")
            .overrideConfigKey("quarkus.irods.auth.allow-insecure-irods-scheme", "true")
            .overrideConfigKey("quarkus.irods.negotiation", "dont-care")
            .overrideConfigKey("quarkus.irods.pool.max-size", "3")
            .overrideConfigKey("quarkus.irods.transfer.chunk-size", "1M")
            .overrideConfigKey("quarkus.irods.default-resource", "altResc");

    @Inject
    IrodsClient client;

    @Inject
    BlockingIrodsClient blocking;

    @Inject
    IrodsAuthenticator authenticator;

    @Test
    void optionsComeFromConfig() {
        IrodsClientOptions o = client.options();
        assertThat(o.zone()).isEqualTo("tempZone");
        assertThat(o.username()).isEqualTo("rods");
        assertThat(o.host()).isEqualTo("localhost");
        assertThat(o.port()).isEqualTo(1247);
        assertThat(o.pool().maxSize()).isEqualTo(3);
        assertThat(o.chunkSize()).isEqualTo(1048576);
        assertThat(o.authScheme()).isEqualTo(AuthScheme.PAM_PASSWORD);
        assertThat(o.allowInsecurePam()).isTrue();
        assertThat(o.allowInsecureIrodsScheme()).isTrue();
        assertThat(o.negotiation()).isEqualTo(Negotiation.DONT_CARE);
        assertThat(o.parallelStreams()).isEqualTo(4);
        assertThat(o.defaultResource()).isEqualTo("altResc");
        assertThat(o.verifyHostname()).isTrue();
        assertThat(o.trustOptions()).isNull();
    }

    @Test
    void blockingClientWrapsTheSameOptions() {
        assertThat(blocking.asyncClient().options().pool().maxSize()).isEqualTo(3);
    }

    @Test
    void defaultAuthenticatorIsConfigBacked() {
        assertThat(authenticator.getClass().getName()).contains(ConfigAuthenticator.class.getSimpleName());
        // The password must not leak through toString of what the authenticator returns.
        assertThat(authenticator.credentials().await().indefinitely().toString()).doesNotContain("secret-pw");
    }
}
