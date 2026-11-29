package org.sitenetsoft.quarkus.irods.client.auth;

import java.util.Optional;

/** Outcome of a successful login. {@code derived} is present when the flow produced a replacement credential. */
public record AuthResult(Optional<DerivedCredential> derived) {
}
