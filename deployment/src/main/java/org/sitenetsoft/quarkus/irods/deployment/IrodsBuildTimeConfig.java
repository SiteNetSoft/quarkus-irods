package org.sitenetsoft.quarkus.irods.deployment;

import org.sitenetsoft.quarkus.irods.deployment.devservices.IrodsDevServicesConfig;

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

    /** Dev Services settings. */
    IrodsDevServicesConfig devservices();

    /** Health check settings. */
    @ConfigGroup
    interface HealthConfig {
        /** Whether a readiness health check is published when SmallRye Health is present. */
        @WithDefault("true")
        boolean enabled();
    }
}
