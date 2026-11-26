package org.sitenetsoft.quarkus.irods.client;

import java.time.Duration;

import org.sitenetsoft.quarkus.irods.client.pool.PoolOptions;

import io.vertx.core.net.KeyCertOptions;
import io.vertx.core.net.TrustOptions;

/**
 * Everything needed to open, secure and use connections to one iRODS zone. Immutable; build it
 * with {@link #builder()}, which fills in the defaults and validates.
 *
 * @param host iRODS server host name; also the name the TLS certificate must match
 * @param port iRODS server port
 * @param zone the client user's zone (required)
 * @param username the client user
 * @param proxyUsername the user that authenticates on the client user's behalf (defaults to {@code username})
 * @param proxyZone the proxy user's zone (defaults to {@code zone})
 * @param authScheme how to authenticate
 * @param authTtlHours lifetime requested for time-limited passwords; 0 = server default
 * @param allowInsecurePam allow PAM passwords over a connection that is not TLS
 * @param allowInsecureIrodsScheme allow the irods scheme's password or session token over a connection that is not TLS
 * @param negotiation the client's TLS policy
 * @param trustOptions certificates to trust for TLS; null = the JVM's default trust store
 * @param keyCertOptions client certificate for TLS, or null
 * @param verifyHostname check that the server certificate matches {@code host}
 * @param encryptionAlgorithm sent to the server after the TLS upgrade (iRODS parallel-transfer encryption)
 * @param encryptionKeySize key size in bytes, also the length of the shared secret
 * @param encryptionSaltSize salt size in bytes
 * @param encryptionHashRounds key-derivation hash rounds
 * @param appName sent in the startup pack; the server shows it as the client program
 * @param tcpNoDelay disable Nagle's algorithm
 * @param connectTimeout limit for the TCP connect, for the handshake that follows, and, separately,
 *        for the login (the authenticator's credentials call plus the authentication round trips)
 * @param pool connection pool settings
 * @param chunkSize bytes per read/write call, 64 KiB to 32 MiB
 * @param parallelStreams connections used by parallel transfers
 * @param defaultResource default resource for new data objects when a call names none (sent as
 *        the DEF_RESC_NAME keyword, as the icommands send irods_default_resource), or null for the
 *        server's default
 */
public record IrodsClientOptions(
        String host,
        int port,
        String zone,
        String username,
        String proxyUsername,
        String proxyZone,
        AuthScheme authScheme,
        int authTtlHours,
        boolean allowInsecurePam,
        boolean allowInsecureIrodsScheme,
        Negotiation negotiation,
        TrustOptions trustOptions,
        KeyCertOptions keyCertOptions,
        boolean verifyHostname,
        String encryptionAlgorithm,
        int encryptionKeySize,
        int encryptionSaltSize,
        int encryptionHashRounds,
        String appName,
        boolean tcpNoDelay,
        Duration connectTimeout,
        PoolOptions pool,
        int chunkSize,
        int parallelStreams,
        String defaultResource) {

    public static final int MIN_CHUNK_SIZE = 64 * 1024;
    public static final int MAX_CHUNK_SIZE = 32 * 1024 * 1024;

    public static Builder builder() {
        return new Builder();
    }

    /** Collects the settings; every field starts at its default. */
    public static final class Builder {
        private String host = "localhost";
        private int port = 1247;
        private String zone;
        private String username;
        private String proxyUsername; // null = same as username
        private String proxyZone; // null = same as zone
        private AuthScheme authScheme = AuthScheme.NATIVE;
        private int authTtlHours = 0;
        private boolean allowInsecurePam = false;
        private boolean allowInsecureIrodsScheme = false;
        private Negotiation negotiation = Negotiation.REQUIRE;
        private TrustOptions trustOptions;
        private KeyCertOptions keyCertOptions;
        private boolean verifyHostname = true;
        private String encryptionAlgorithm = "AES-256-CBC";
        private int encryptionKeySize = 32;
        private int encryptionSaltSize = 8;
        private int encryptionHashRounds = 16;
        private String appName = "quarkus-irods";
        private boolean tcpNoDelay = true;
        private Duration connectTimeout = Duration.ofSeconds(10);
        private PoolOptions pool = PoolOptions.defaults();
        private int chunkSize = 4 * 1024 * 1024;
        private int parallelStreams = 4;
        private String defaultResource;

        private Builder() {
        }

        public Builder host(String host) {
            this.host = host;
            return this;
        }

        public Builder port(int port) {
            this.port = port;
            return this;
        }

        public Builder zone(String zone) {
            this.zone = zone;
            return this;
        }

        public Builder username(String username) {
            this.username = username;
            return this;
        }

        public Builder proxyUsername(String proxyUsername) {
            this.proxyUsername = proxyUsername;
            return this;
        }

        public Builder proxyZone(String proxyZone) {
            this.proxyZone = proxyZone;
            return this;
        }

        public Builder authScheme(AuthScheme authScheme) {
            this.authScheme = authScheme;
            return this;
        }

        public Builder authTtlHours(int authTtlHours) {
            this.authTtlHours = authTtlHours;
            return this;
        }

        public Builder allowInsecurePam(boolean allowInsecurePam) {
            this.allowInsecurePam = allowInsecurePam;
            return this;
        }

        public Builder allowInsecureIrodsScheme(boolean allowInsecureIrodsScheme) {
            this.allowInsecureIrodsScheme = allowInsecureIrodsScheme;
            return this;
        }

        public Builder negotiation(Negotiation negotiation) {
            this.negotiation = negotiation;
            return this;
        }

        public Builder trustOptions(TrustOptions trustOptions) {
            this.trustOptions = trustOptions;
            return this;
        }

        public Builder keyCertOptions(KeyCertOptions keyCertOptions) {
            this.keyCertOptions = keyCertOptions;
            return this;
        }

        public Builder verifyHostname(boolean verifyHostname) {
            this.verifyHostname = verifyHostname;
            return this;
        }

        public Builder encryptionAlgorithm(String encryptionAlgorithm) {
            this.encryptionAlgorithm = encryptionAlgorithm;
            return this;
        }

        public Builder encryptionKeySize(int encryptionKeySize) {
            this.encryptionKeySize = encryptionKeySize;
            return this;
        }

        public Builder encryptionSaltSize(int encryptionSaltSize) {
            this.encryptionSaltSize = encryptionSaltSize;
            return this;
        }

        public Builder encryptionHashRounds(int encryptionHashRounds) {
            this.encryptionHashRounds = encryptionHashRounds;
            return this;
        }

        public Builder appName(String appName) {
            this.appName = appName;
            return this;
        }

        public Builder tcpNoDelay(boolean tcpNoDelay) {
            this.tcpNoDelay = tcpNoDelay;
            return this;
        }

        public Builder connectTimeout(Duration connectTimeout) {
            this.connectTimeout = connectTimeout;
            return this;
        }

        public Builder pool(PoolOptions pool) {
            this.pool = pool;
            return this;
        }

        public Builder chunkSize(int chunkSize) {
            this.chunkSize = chunkSize;
            return this;
        }

        public Builder parallelStreams(int parallelStreams) {
            this.parallelStreams = parallelStreams;
            return this;
        }

        public Builder defaultResource(String defaultResource) {
            this.defaultResource = defaultResource;
            return this;
        }

        /**
         * @throws IllegalArgumentException naming the field if {@code zone} is blank, {@code chunkSize}
         *         is out of range, or host, negotiation, authScheme, encryptionAlgorithm,
         *         connectTimeout or pool is null
         */
        public IrodsClientOptions build() {
            if (zone == null || zone.isBlank()) {
                throw new IllegalArgumentException("zone must not be blank");
            }
            // Fail closed: a null here (e.g. from config mapping) must not silently mean "default"
            // or, for negotiation, "plain TCP allowed".
            requireNonNull(host, "host");
            requireNonNull(negotiation, "negotiation");
            requireNonNull(authScheme, "authScheme");
            requireNonNull(encryptionAlgorithm, "encryptionAlgorithm");
            requireNonNull(connectTimeout, "connectTimeout");
            requireNonNull(pool, "pool");
            if (chunkSize < MIN_CHUNK_SIZE || chunkSize > MAX_CHUNK_SIZE) {
                throw new IllegalArgumentException("chunkSize must be between " + MIN_CHUNK_SIZE + " and "
                        + MAX_CHUNK_SIZE + " bytes, was " + chunkSize);
            }
            return new IrodsClientOptions(host, port, zone, username,
                    proxyUsername == null ? username : proxyUsername,
                    proxyZone == null ? zone : proxyZone,
                    authScheme, authTtlHours, allowInsecurePam, allowInsecureIrodsScheme, negotiation,
                    trustOptions, keyCertOptions, verifyHostname,
                    encryptionAlgorithm, encryptionKeySize, encryptionSaltSize, encryptionHashRounds,
                    appName, tcpNoDelay, connectTimeout, pool, chunkSize, parallelStreams, defaultResource);
        }

        private static void requireNonNull(Object value, String field) {
            if (value == null) {
                throw new IllegalArgumentException(field + " must not be null");
            }
        }
    }
}
