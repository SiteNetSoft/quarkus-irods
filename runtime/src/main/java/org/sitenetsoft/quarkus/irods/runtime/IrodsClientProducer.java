package org.sitenetsoft.quarkus.irods.runtime;

import java.time.Duration;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import org.jboss.logging.Logger;
import org.sitenetsoft.quarkus.irods.client.BlockingIrodsClient;
import org.sitenetsoft.quarkus.irods.client.IrodsAuthenticator;
import org.sitenetsoft.quarkus.irods.client.IrodsClient;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.pool.PoolOptions;

import io.quarkus.runtime.Startup;
import io.quarkus.tls.TlsConfiguration;
import io.quarkus.tls.TlsConfigurationRegistry;
import io.vertx.core.Vertx;

/**
 * Builds the {@link IrodsClient} and {@link BlockingIrodsClient} beans from {@code quarkus.irods.*}.
 *
 * <p>Both beans are {@code @ApplicationScoped}, so the real client is created on the first method call
 * through the injected proxy, not at boot. That is what lets the application start without a zone or a
 * server: a missing zone fails on first use. Creating the client opens no connection; the pool connects
 * on demand.
 *
 * <p>The producer itself is created at startup ({@code @Startup}), on the main thread. Its
 * {@link IrodsConfig} is a synthetic CDI bean, and ArC builds it by loading
 * {@code jakarta.enterprise.inject.spi.InjectionPoint} through the current thread's context class loader.
 * The class loaded that way has to be the application's own copy. If the first call on the client came
 * from a thread with another context class loader (a ForkJoinPool common-pool worker, used by
 * CompletableFuture.runAsync, has the system class loader), dev and test mode would load a second
 * copy of that class. The config bean would then fail with "A synthetic injection point was not
 * declared". Creating the producer at startup avoids this. Nothing here needs a zone or a server.
 */
@Startup
@Singleton
public class IrodsClientProducer {

    private static final Logger LOG = Logger.getLogger(IrodsClientProducer.class);

    /** Longest wait for the pool to close at shutdown, so a dead server cannot hang the stop. */
    static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(10);

    private final IrodsConfig config;
    private final Vertx vertx;
    private final IrodsAuthenticator authenticator;
    private final TlsConfigurationRegistry tlsRegistry;

    @Inject
    public IrodsClientProducer(IrodsConfig config, Vertx vertx, IrodsAuthenticator authenticator,
            TlsConfigurationRegistry tlsRegistry) {
        this.config = config;
        this.vertx = vertx;
        this.authenticator = authenticator;
        this.tlsRegistry = tlsRegistry;
    }

    /** The client this producer made, or null before the first use. Lets metrics look without creating. */
    private volatile IrodsClient created;

    @Produces
    @ApplicationScoped
    public IrodsClient irodsClient() {
        IrodsClient client = IrodsClient.create(vertx, toOptions(), authenticator);
        created = client;
        return client;
    }

    /** The real client if it has been created already, else null. Never creates it. */
    IrodsClient currentClient() {
        return created;
    }

    @Produces
    @ApplicationScoped
    public BlockingIrodsClient blockingIrodsClient(IrodsClient client) {
        return new BlockingIrodsClient(client);
    }

    void closeClient(@Disposes IrodsClient client) {
        created = null;
        try {
            client.closeAsync().await().atMost(CLOSE_TIMEOUT);
        } catch (RuntimeException e) {
            // Shutdown must go on; the sockets die with the process anyway.
            LOG.warn("Closing the iRODS client did not finish cleanly", e);
        }
    }

    /** Translates the configuration. Throws IllegalStateException for missing required or unknown settings. */
    IrodsClientOptions toOptions() {
        String zone = config.zone().orElse(null);
        if (zone == null || zone.isBlank()) {
            throw new IllegalStateException("quarkus.irods.zone is required");
        }
        IrodsClientOptions.Builder b = IrodsClientOptions.builder()
                .host(config.host())
                .port(config.port())
                .zone(zone)
                .username(config.username().orElse(null))
                .proxyUsername(config.proxyUsername().orElse(null))
                .proxyZone(config.proxyZone().orElse(null))
                .authScheme(config.authScheme())
                .authTtlHours(config.auth().ttl())
                .allowInsecurePam(config.auth().allowInsecurePam())
                .allowInsecureIrodsScheme(config.auth().allowInsecureIrodsScheme())
                .negotiation(config.negotiation())
                .encryptionAlgorithm(config.encryption().algorithm())
                .encryptionKeySize(config.encryption().keySize())
                .encryptionSaltSize(config.encryption().saltSize())
                .encryptionHashRounds(config.encryption().hashRounds())
                .appName(config.appName())
                .pool(new PoolOptions(config.pool().maxSize(), config.pool().acquireTimeout(),
                        config.pool().idleTimeout(), config.pool().maxLifetime(),
                        config.pool().validationInterval()))
                .chunkSize(Math.toIntExact(config.transfer().chunkSize().asLongValue()))
                .parallelStreams(config.transfer().parallelStreams())
                .defaultResource(config.defaultResource().orElse(null));

        if (config.tlsConfigurationName().isPresent()) {
            String name = config.tlsConfigurationName().get();
            TlsConfiguration tls = tlsRegistry.get(name).orElseThrow(() -> new IllegalStateException(
                    "quarkus.irods.tls-configuration-name refers to '" + name
                            + "', but no TLS configuration with that name exists"));
            b.trustOptions(tls.getTrustStoreOptions());
            b.keyCertOptions(tls.getKeyStoreOptions());
            // The registry's algorithm "NONE" switches hostname verification off; anything else (or
            // nothing) keeps it on.
            b.verifyHostname(!tls.getHostnameVerificationAlgorithm().map("NONE"::equalsIgnoreCase).orElse(false));
        }
        // Without a TLS configuration name: trust and key stay null (JVM default trust store) and
        // verifyHostname keeps the builder's default, true.
        return b.build();
    }
}
