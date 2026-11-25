package org.sitenetsoft.quarkus.irods.deployment;

import io.quarkus.runtime.annotations.ConfigGroup;
import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

/** Build-time configuration of the iRODS extension. */
@ConfigMapping(prefix = "quarkus.irods")
@ConfigRoot(phase = ConfigPhase.BUILD_TIME)
public interface IrodsBuildTimeConfig {

    /** Health check settings. */
    HealthConfig health();

    /** Dev Services settings. Task 17 adds the remaining keys. */
    DevServicesConfig devservices();

    /** Health check settings. */
    @ConfigGroup
    interface HealthConfig {
        /** Whether a readiness health check is published when SmallRye Health is present. */
        @WithDefault("true")
        boolean enabled();
    }

    /** Dev Services settings. */
    @ConfigGroup
    interface DevServicesConfig {
        /** Whether Dev Services starts an iRODS server in dev and test mode. */
        @WithDefault("true")
        boolean enabled();
    }
}
