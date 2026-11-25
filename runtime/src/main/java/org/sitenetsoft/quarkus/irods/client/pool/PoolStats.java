package org.sitenetsoft.quarkus.irods.client.pool;

/**
 * A snapshot of the pool's counters.
 *
 * @param active connections handed out and not yet released
 * @param idle open connections waiting to be reused
 * @param waiters acquires parked until enough connections are free
 * @param acquisitions connections handed out since the pool started (an acquire of n counts n)
 * @param timeouts acquires that gave up after the acquire timeout
 */
public record PoolStats(int active, int idle, int waiters, long acquisitions, long timeouts) {
}
