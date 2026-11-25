package org.sitenetsoft.quarkus.irods.client;

import java.util.Objects;

/**
 * A secret used to authenticate. {@code toString()} never shows the value, so credentials are
 * safe to log by accident.
 */
public sealed interface IrodsCredentials permits IrodsCredentials.Password, IrodsCredentials.SessionToken {

    /** A password (native, PAM or iRODS scheme). */
    record Password(String value) implements IrodsCredentials {
        public Password {
            Objects.requireNonNull(value, "value");
        }

        @Override
        public String toString() {
            return "Password[hidden]";
        }
    }

    /** A token that stands for an already authenticated session (used by schemes added later). */
    record SessionToken(String value) implements IrodsCredentials {
        public SessionToken {
            Objects.requireNonNull(value, "value");
        }

        @Override
        public String toString() {
            return "SessionToken[hidden]";
        }
    }
}
