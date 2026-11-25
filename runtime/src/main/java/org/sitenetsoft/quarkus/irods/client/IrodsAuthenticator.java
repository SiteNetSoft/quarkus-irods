package org.sitenetsoft.quarkus.irods.client;

import io.smallrye.mutiny.Uni;

/** Supplies credentials when a connection has to (re)authenticate, so they need not be kept in options. */
@FunctionalInterface
public interface IrodsAuthenticator {

    Uni<IrodsCredentials> credentials();
}
