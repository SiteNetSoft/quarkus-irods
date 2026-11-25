package org.sitenetsoft.quarkus.irods.deployment;

import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;

/** Build steps for the quarkus-irods extension. */
class IrodsProcessor {

    static final String FEATURE = "irods";

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem(FEATURE);
    }
}
