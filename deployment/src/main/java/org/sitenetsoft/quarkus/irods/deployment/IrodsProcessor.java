package org.sitenetsoft.quarkus.irods.deployment;

import org.sitenetsoft.quarkus.irods.runtime.ConfigAuthenticator;
import org.sitenetsoft.quarkus.irods.runtime.IrodsClientProducer;

import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.Capabilities;
import io.quarkus.deployment.Capability;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.smallrye.health.deployment.spi.HealthBuildItem;

/** Build steps for the quarkus-irods extension. */
class IrodsProcessor {

    static final String FEATURE = "irods";

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem(FEATURE);
    }

    /** The producer and the default authenticator are plain classes without a bean-defining annotation scan. */
    @BuildStep
    AdditionalBeanBuildItem beans() {
        return AdditionalBeanBuildItem.builder()
                .addBeanClasses(IrodsClientProducer.class, ConfigAuthenticator.class)
                .setUnremovable()
                .build();
    }

    // Class names as strings on purpose: the runtime classes below use smallrye-health or Micrometer
    // types, and a class literal would load them (and fail) in apps that lack those libraries.
    static final String READINESS_CHECK = "org.sitenetsoft.quarkus.irods.runtime.IrodsReadinessCheck";
    static final String POOL_METRICS_BINDER = "org.sitenetsoft.quarkus.irods.runtime.IrodsPoolMetricsBinder";

    /** The readiness check, when SmallRye Health is present. quarkus.irods.health.enabled switches it off. */
    @BuildStep
    void healthCheck(Capabilities capabilities, IrodsBuildTimeConfig config,
            BuildProducer<HealthBuildItem> health) {
        if (capabilities.isPresent(Capability.SMALLRYE_HEALTH)) {
            health.produce(new HealthBuildItem(READINESS_CHECK, config.health().enabled()));
        }
    }

    /** The pool meters, when Micrometer is present (it provides the io.quarkus.metrics capability). Unremovable: nothing injects the binder by type. */
    @BuildStep
    void poolMetrics(Capabilities capabilities, BuildProducer<AdditionalBeanBuildItem> beans) {
        if (capabilities.isPresent(Capability.METRICS)) {
            beans.produce(AdditionalBeanBuildItem.builder().addBeanClass(POOL_METRICS_BINDER).setUnremovable().build());
        }
    }
}
