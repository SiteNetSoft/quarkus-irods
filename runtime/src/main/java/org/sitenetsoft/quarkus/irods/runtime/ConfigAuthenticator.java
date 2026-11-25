package org.sitenetsoft.quarkus.irods.runtime;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import org.sitenetsoft.quarkus.irods.client.IrodsAuthenticator;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials;

import io.quarkus.arc.DefaultBean;
import io.smallrye.mutiny.Uni;

/**
 * Credentials from {@code quarkus.irods.session-token} or {@code quarkus.irods.password}. Used only when
 * the application has no {@link IrodsAuthenticator} bean of its own. The secret is read on each call and
 * never put in a message.
 */
@DefaultBean
@Singleton
public class ConfigAuthenticator implements IrodsAuthenticator {

    private final IrodsConfig config;

    @Inject
    public ConfigAuthenticator(IrodsConfig config) {
        this.config = config;
    }

    @Override
    public Uni<IrodsCredentials> credentials() {
        if (config.sessionToken().isPresent()) {
            return Uni.createFrom().item(new IrodsCredentials.SessionToken(config.sessionToken().get()));
        }
        if (config.password().isPresent()) {
            return Uni.createFrom().item(new IrodsCredentials.Password(config.password().get()));
        }
        return Uni.createFrom().failure(new IllegalStateException(
                "quarkus.irods.password or quarkus.irods.session-token is required (or provide an IrodsAuthenticator bean)"));
    }
}
