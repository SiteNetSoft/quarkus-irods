package org.sitenetsoft.quarkus.irods.runtime;

import java.time.Duration;
import java.util.Optional;

import org.sitenetsoft.quarkus.irods.client.AuthScheme;
import org.sitenetsoft.quarkus.irods.client.Negotiation;

import io.quarkus.runtime.annotations.ConfigDocDefault;
import io.quarkus.runtime.annotations.ConfigGroup;
import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.quarkus.runtime.configuration.MemorySize;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;

/**
 * Run-time configuration of the iRODS client. Enum values are written in kebab case, for example
 * {@code pam-password} or {@code dont-care}; {@code pam_password} is accepted too.
 */
@ConfigMapping(prefix = "quarkus.irods")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface IrodsConfig {

    /** iRODS server host name. */
    @WithDefault("localhost")
    String host();

    /** iRODS server port. */
    @WithDefault("1247")
    int port();

    /** The client user's zone. Required; checked on first use of the client, not at boot. */
    Optional<String> zone();

    /** The client user. */
    Optional<String> username();

    /**
     * The user's password. Required for every auth scheme unless an {@code IrodsAuthenticator} bean or
     * {@code session-token} is provided. Never logged.
     */
    Optional<String> password();

    /** A session token to authenticate with instead of a password. Never logged. */
    Optional<String> sessionToken();

    /** The user that authenticates on the client user's behalf. Defaults to the client user. */
    Optional<String> proxyUsername();

    /** The proxy user's zone. Defaults to the client zone. */
    Optional<String> proxyZone();

    /** How to authenticate: {@code native}, {@code pam_password} or {@code irods}. */
    @WithDefault("native")
    AuthScheme authScheme();

    /** Authentication settings. */
    Auth auth();

    /** The client's TLS policy: {@code require}, {@code dont-care} or {@code refuse}. */
    @WithDefault("require")
    Negotiation negotiation();

    /**
     * Name of a Quarkus TLS registry configuration for the TLS upgrade (trust store, client certificate,
     * hostname verification). Unset: the JVM's default trust store and hostname verification on.
     */
    Optional<String> tlsConfigurationName();

    /** Settings sent to the server after the TLS upgrade. */
    Encryption encryption();

    /** Prefix of the startup option string; the server shows it as the client program. */
    @WithDefault("quarkus-irods")
    String appName();

    /** Connection pool settings. */
    Pool pool();

    /** Data transfer settings. */
    Transfer transfer();

    /**
     * Default resource for new data objects (sent as the DEF_RESC_NAME keyword when a call names
     * no resource). Unset: the server's default.
     */
    Optional<String> defaultResource();

    /** Authentication settings. */
    @ConfigGroup
    interface Auth {
        /** Hours of lifetime requested for a time-limited password; 0 = server default. */
        @WithDefault("0")
        int ttl();

        /** Allow a PAM password over a connection without TLS. */
        @WithDefault("false")
        boolean allowInsecurePam();

        /** Allow the irods scheme's password or session token over a connection without TLS. */
        @WithDefault("false")
        boolean allowInsecureIrodsScheme();
    }

    /** Encryption settings for parallel transfer. */
    @ConfigGroup
    interface Encryption {
        /** Algorithm name. */
        @WithDefault("AES-256-CBC")
        String algorithm();

        /** Key size in bytes. */
        @WithDefault("32")
        int keySize();

        /** Salt size in bytes. */
        @WithDefault("8")
        int saltSize();

        /** Key-derivation hash rounds. */
        @WithDefault("16")
        int hashRounds();
    }

    /** Connection pool settings. */
    @ConfigGroup
    interface Pool {
        /** Maximum number of connections. */
        @WithDefault("8")
        int maxSize();

        /** How long a caller waits for a free connection. */
        @WithDefault("30s")
        Duration acquireTimeout();

        /** Idle connections are closed after this long. */
        @WithDefault("5m")
        Duration idleTimeout();

        /** Connections are replaced after this age. */
        @WithDefault("30m")
        Duration maxLifetime();

        /** A connection idle longer than this is probed before it is handed out. */
        @WithDefault("60s")
        Duration validationInterval();
    }

    /** Data transfer settings. */
    @ConfigGroup
    interface Transfer {
        /** Bytes per read/write request. */
        @WithDefault("4M")
        MemorySize chunkSize();

        /** Default number of connections for {@code writeParallel}. */
        @WithDefault("4")
        int parallelStreams();
    }
}
