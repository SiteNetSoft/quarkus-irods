package org.sitenetsoft.quarkus.irods.deployment;

import org.sitenetsoft.quarkus.irods.runtime.ConfigAuthenticator;
import org.sitenetsoft.quarkus.irods.runtime.IrodsClientProducer;

import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;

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
}
