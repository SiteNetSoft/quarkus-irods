package org.sitenetsoft.quarkus.irods.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.sitenetsoft.quarkus.irods.client.IrodsAuthenticator;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials;

import io.quarkus.test.QuarkusUnitTest;
import io.smallrye.mutiny.Uni;

/** An application IrodsAuthenticator bean replaces the config-backed default. */
class CustomAuthenticatorTest {

    @RegisterExtension
    static final QuarkusUnitTest app = new QuarkusUnitTest()
            .withApplicationRoot(jar -> jar.addClass(MyAuthenticator.class))
            .overrideConfigKey("quarkus.irods.devservices.enabled", "false")
            .overrideConfigKey("quarkus.irods.zone", "tempZone");

    @Inject
    IrodsAuthenticator authenticator;

    @Test
    void applicationBeanWins() {
        // Unwrap the client proxy: the contextual instance's class is what we want.
        assertThat(authenticator.credentials().await().indefinitely())
                .isEqualTo(new IrodsCredentials.Password("from-app"));
        assertThat(authenticator.getClass().getName()).contains("MyAuthenticator");
    }

    @ApplicationScoped
    public static class MyAuthenticator implements IrodsAuthenticator {
        @Override
        public Uni<IrodsCredentials> credentials() {
            return Uni.createFrom().item(new IrodsCredentials.Password("from-app"));
        }
    }
}
