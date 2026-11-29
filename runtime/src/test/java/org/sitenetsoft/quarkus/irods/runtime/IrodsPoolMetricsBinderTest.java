package org.sitenetsoft.quarkus.irods.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/** Reading the gauges must not create the client; before it exists everything reads 0. */
class IrodsPoolMetricsBinderTest {

    @Test
    void zeroBeforeTheClientExists() {
        IrodsClientProducer producer = new IrodsClientProducer(null, null, null, null);
        IrodsPoolMetricsBinder binder = new IrodsPoolMetricsBinder();
        binder.producer = producer;
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        binder.bindTo(registry);

        assertThat(registry.get("irods.pool.active").gauge().value()).isZero();
        assertThat(registry.get("irods.pool.idle").gauge().value()).isZero();
        assertThat(registry.get("irods.pool.waiters").gauge().value()).isZero();
        assertThat(registry.get("irods.pool.acquisitions").functionCounter().count()).isZero();
        assertThat(registry.get("irods.pool.timeouts").functionCounter().count()).isZero();
        assertThat(producer.currentClient()).isNull();
    }
}
