package org.sitenetsoft.quarkus.irods.runtime.devui;

import java.time.Duration;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.sitenetsoft.quarkus.irods.client.IrodsClient;
import org.sitenetsoft.quarkus.irods.client.connection.ConnectionInfo;
import org.sitenetsoft.quarkus.irods.client.pool.PoolStats;

import io.smallrye.mutiny.Uni;

/** Dev UI JSON-RPC backend of the iRODS card. Registered only in local development. */
@ApplicationScoped
public class IrodsJsonRpcService {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final PoolStats EMPTY = new PoolStats(0, 0, 0, 0, 0);

    /**
     * What the card shows.
     *
     * @param connected true when a connection to the server worked
     * @param zone the configured zone, or null if unknown
     * @param relVersion the server's release version, null while not connected
     * @param secure true when the connection runs over TLS (the negotiation result)
     * @param pool the pool counters
     * @param error why the server could not be reached; null when connected
     */
    public record Info(boolean connected, String zone, String relVersion, boolean secure, PoolStats pool,
            String error) {
    }

    @Inject
    IrodsClient client;

    /** Replaces the injected client; for tests that build the service by hand. */
    public void setClient(IrodsClient client) {
        this.client = client;
    }

    /**
     * Describes the server and the pool. If no connection has been made yet this opens one (dev mode
     * only), because the card has nothing to show before that. It never throws: failures give a
     * "not connected" Info with the error text, within 5 s.
     */
    public Uni<Info> info() {
        try {
            String zone = client.options().zone();
            return client.withConnection(conn -> Uni.createFrom().item(conn.info()))
                    .ifNoItem().after(TIMEOUT).fail()
                    .map(ci -> connected(zone, ci))
                    .onFailure().recoverWithItem(t -> notConnected(zone, t));
        } catch (RuntimeException e) {
            return Uni.createFrom().item(notConnected(null, e));
        }
    }

    private Info connected(String zone, ConnectionInfo ci) {
        return new Info(true, zone, ci.relVersion(), ci.secure(), client.poolStats(), null);
    }

    private Info notConnected(String zone, Throwable t) {
        PoolStats stats;
        try {
            stats = client.poolStats();
        } catch (RuntimeException e) {
            stats = EMPTY;
        }
        return new Info(false, zone, null, false, stats,
                t.getClass().getSimpleName() + (t.getMessage() == null ? "" : ": " + t.getMessage()));
    }
}
