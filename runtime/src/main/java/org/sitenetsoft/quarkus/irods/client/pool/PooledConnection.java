package org.sitenetsoft.quarkus.irods.client.pool;

import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;

/**
 * A connection borrowed from an {@link IrodsPool}. Call {@link #release()} when done; until then
 * nobody else gets it.
 */
public final class PooledConnection {

    private final IrodsPool pool;
    private final IrodsPool.Lease lease;
    private final IrodsConnection connection;

    PooledConnection(IrodsPool pool, IrodsPool.Lease lease, IrodsConnection connection) {
        this.pool = pool;
        this.lease = lease;
        this.connection = connection;
    }

    public IrodsConnection connection() {
        return connection;
    }

    /**
     * Gives the connection back, from any thread. Idempotent. A connection that is no longer
     * usable, is past its maximum lifetime or belongs to a closed pool is disconnected instead
     * of being kept.
     */
    public void release() {
        pool.endLease(lease, false);
    }
}
