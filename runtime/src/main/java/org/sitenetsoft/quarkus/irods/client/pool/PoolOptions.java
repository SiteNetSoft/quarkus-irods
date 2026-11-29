package org.sitenetsoft.quarkus.irods.client.pool;

import java.time.Duration;

/**
 * Connection pool settings (used by the pool, Task 8).
 *
 * @param maxSize most connections open at once
 * @param acquireTimeout how long an acquire waits for a free connection
 * @param idleTimeout an unused connection is closed after this long
 * @param maxLifetime a connection is closed after this long, used or not
 * @param validationInterval an idle connection is checked before reuse if unused this long
 */
public record PoolOptions(int maxSize, Duration acquireTimeout, Duration idleTimeout, Duration maxLifetime,
        Duration validationInterval) {

    public static PoolOptions defaults() {
        return new PoolOptions(8, Duration.ofSeconds(30), Duration.ofMinutes(5), Duration.ofMinutes(30),
                Duration.ofSeconds(60));
    }
}
