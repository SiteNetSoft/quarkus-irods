package org.sitenetsoft.quarkus.irods.deployment.devui;

import org.sitenetsoft.quarkus.irods.runtime.devui.IrodsJsonRpcService;

import io.quarkus.deployment.IsLocalDevelopment;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.devui.spi.JsonRPCProvidersBuildItem;
import io.quarkus.devui.spi.page.CardPageBuildItem;
import io.quarkus.devui.spi.page.Page;

/** Build steps of the iRODS Dev UI card (local development only). */
class IrodsDevUIProcessor {

    /** One card with one page: zone, server version, negotiation result and pool counters. */
    @BuildStep(onlyIf = IsLocalDevelopment.class)
    CardPageBuildItem card() {
        CardPageBuildItem card = new CardPageBuildItem();
        card.addPage(Page.webComponentPageBuilder()
                .title("iRODS server")
                .icon("font-awesome-solid:database")
                .componentLink("qwc-irods-card.js"));
        return card;
    }

    @BuildStep(onlyIf = IsLocalDevelopment.class)
    JsonRPCProvidersBuildItem jsonRpc() {
        return new JsonRPCProvidersBuildItem(IrodsJsonRpcService.class);
    }
}
