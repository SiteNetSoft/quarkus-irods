package org.sitenetsoft.quarkus.irods.runtime;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import org.sitenetsoft.quarkus.irods.client.IrodsClient;
import org.sitenetsoft.quarkus.irods.client.pool.PoolStats;

import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;

/**
 * Publishes the pool counters as Micrometer meters. Only registered when Micrometer is present.
 *
 * <p>Meters read {@link IrodsClient#poolStats()} when scraped. They never create the client: while
 * the client bean has not been created yet they read 0, so metrics do not open a connection or fail
 * on a missing zone. Prometheus appends {@code _total} to the two function counters.
 */
@Singleton
public class IrodsPoolMetricsBinder implements MeterBinder {

    private static final PoolStats EMPTY = new PoolStats(0, 0, 0, 0, 0);

    @Inject
    IrodsClientProducer producer;

    @Override
    public void bindTo(MeterRegistry registry) {
        Gauge.builder("irods.pool.active", this, b -> b.stats().active())
                .description("Connections handed out and not yet released").register(registry);
        Gauge.builder("irods.pool.idle", this, b -> b.stats().idle())
                .description("Open connections waiting to be reused").register(registry);
        Gauge.builder("irods.pool.waiters", this, b -> b.stats().waiters())
                .description("Acquires waiting for a free connection").register(registry);
        FunctionCounter.builder("irods.pool.acquisitions", this, b -> b.stats().acquisitions())
                .description("Connections handed out since the pool started").register(registry);
        FunctionCounter.builder("irods.pool.timeouts", this, b -> b.stats().timeouts())
                .description("Acquires that gave up after the acquire timeout").register(registry);
    }

    private PoolStats stats() {
        IrodsClient client = producer.currentClient();
        return client == null ? EMPTY : client.poolStats();
    }
}
