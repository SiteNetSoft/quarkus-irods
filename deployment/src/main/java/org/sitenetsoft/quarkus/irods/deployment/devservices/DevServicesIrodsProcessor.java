package org.sitenetsoft.quarkus.irods.deployment.devservices;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import org.jboss.logging.Logger;
import org.sitenetsoft.quarkus.irods.deployment.IrodsBuildTimeConfig;

import io.quarkus.deployment.IsDevServicesSupportedByLaunchMode;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.BuildSteps;
import io.quarkus.deployment.builditem.DevServicesComposeProjectBuildItem;
import io.quarkus.deployment.builditem.DevServicesResultBuildItem;
import io.quarkus.deployment.builditem.DevServicesSharedNetworkBuildItem;
import io.quarkus.deployment.builditem.DockerStatusBuildItem;
import io.quarkus.deployment.builditem.LaunchModeBuildItem;
import io.quarkus.deployment.dev.devservices.DevServicesConfig;
import io.quarkus.devservices.common.ContainerAddress;
import io.quarkus.devservices.common.ContainerLocator;
import io.quarkus.runtime.LaunchMode;
import io.quarkus.runtime.configuration.ConfigUtils;

/**
 * Starts an iRODS server container in dev and test mode, or reuses a shared one, and points the
 * client at it. Follows the quarkus-topaz Dev Service.
 */
@BuildSteps(onlyIf = { IsDevServicesSupportedByLaunchMode.class, DevServicesConfig.Enabled.class })
public class DevServicesIrodsProcessor {

    private static final Logger LOG = Logger.getLogger(DevServicesIrodsProcessor.class);

    static final String FEATURE = "irods";
    static final String HOST = "quarkus.irods.host";
    static final String PORT = "quarkus.irods.port";
    static final String ZONE = "quarkus.irods.zone";
    static final String USERNAME = "quarkus.irods.username";
    static final String PASSWORD = "quarkus.irods.password";
    static final String NEGOTIATION = "quarkus.irods.negotiation";

    /** The dev image has no TLS certificate, so the client must not require TLS. */
    static final String NEGOTIATION_WARNING = "iRODS Dev Service: client-server negotiation set to 'refuse'"
            + " (dev/test only, the dev image has no TLS certificate)";

    private static final Duration DEFAULT_STARTUP_TIMEOUT = Duration.ofSeconds(180);

    private static final ContainerLocator LOCATOR = ContainerLocator.locateContainerWithLabels(
            IrodsContainer.IRODS_PORT, IrodsContainer.DEV_SERVICE_LABEL);

    @BuildStep
    void startIrods(LaunchModeBuildItem launchMode, DockerStatusBuildItem dockerStatus,
            DevServicesComposeProjectBuildItem compose, List<DevServicesSharedNetworkBuildItem> sharedNetwork,
            IrodsBuildTimeConfig config, DevServicesConfig devServicesConfig,
            BuildProducer<DevServicesResultBuildItem> result) {
        IrodsDevServicesConfig cfg = config.devservices();
        if (!cfg.enabled()) {
            LOG.debug("Not starting Dev Services for iRODS: disabled in the config");
            return;
        }
        if (ConfigUtils.isPropertyNonEmpty(HOST)) {
            LOG.debugf("Not starting Dev Services for iRODS: %s is set", HOST);
            return;
        }
        if (!dockerStatus.isContainerRuntimeAvailable()) {
            LOG.infof("Not starting Dev Services for iRODS: no container runtime is available."
                    + " Configure %s or start Docker/Podman", HOST);
            return;
        }

        boolean useSharedNetwork = DevServicesSharedNetworkBuildItem.isSharedNetworkRequired(devServicesConfig,
                sharedNetwork);
        LaunchMode mode = launchMode.getLaunchMode();

        // Reuse a labelled running container if there is one.
        Optional<ContainerAddress> shared = LOCATOR.locateContainer(cfg.serviceName(), cfg.shared(), mode);
        if (shared.isPresent()) {
            ContainerAddress a = shared.get();
            logTarget(a.getHost(), a.getPort(), cfg.zone());
            Map<String, String> conf = new HashMap<>();
            conf.put(HOST, a.getHost());
            conf.put(PORT, String.valueOf(a.getPort()));
            conf.put(ZONE, cfg.zone());
            conf.put(USERNAME, cfg.username());
            conf.put(PASSWORD, cfg.password());
            conf.put(NEGOTIATION, "refuse");
            LOG.warn(NEGOTIATION_WARNING);
            result.produce(DevServicesResultBuildItem.discovered().feature(FEATURE).containerId(a.getId())
                    .config(conf).build());
            return;
        }

        Duration timeout = devServicesConfig.timeout().orElse(DEFAULT_STARTUP_TIMEOUT);
        Map<String, Function<IrodsContainer, String>> provided = new HashMap<>();
        provided.put(HOST, IrodsContainer::appHost);
        provided.put(PORT, c -> String.valueOf(c.appPort()));
        provided.put(ZONE, c -> cfg.zone());
        provided.put(USERNAME, c -> cfg.username());
        provided.put(PASSWORD, c -> cfg.password());
        provided.put(NEGOTIATION, c -> "refuse");

        result.produce(DevServicesResultBuildItem.owned()
                .feature(FEATURE)
                .serviceName(cfg.serviceName())
                .serviceConfig(cfg)
                .startable(() -> new IrodsContainer(cfg.imageName(), cfg, timeout, compose.getDefaultNetworkId(),
                        useSharedNetwork).withSharedServiceLabel(mode, cfg.serviceName()))
                // Runs once per start of the container. Host, port and zone only: the password stays out of the log.
                .postStartHook(c -> {
                    logTarget(c.appHost(), c.appPort(), cfg.zone());
                    LOG.warn(NEGOTIATION_WARNING);
                })
                .configProvider(provided)
                .build());
    }

    private static void logTarget(String host, int port, String zone) {
        LOG.infof("iRODS Dev Service: server at %s:%d, zone %s", host, port, zone);
    }
}
