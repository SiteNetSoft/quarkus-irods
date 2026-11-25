package org.sitenetsoft.quarkus.irods.deployment.devservices;

import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import org.jboss.logging.Logger;
import org.sitenetsoft.quarkus.irods.deployment.IrodsBuildTimeConfig;
import org.testcontainers.DockerClientFactory;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.async.ResultCallback;

import io.quarkus.deployment.IsDevServicesSupportedByLaunchMode;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.BuildSteps;
import io.quarkus.deployment.builditem.DevServicesComposeProjectBuildItem;
import io.quarkus.deployment.builditem.DevServicesResultBuildItem;
import io.quarkus.deployment.builditem.DevServicesSharedNetworkBuildItem;
import io.quarkus.deployment.builditem.DockerStatusBuildItem;
import io.quarkus.deployment.builditem.LaunchModeBuildItem;
import io.quarkus.deployment.pkg.builditem.OutputTargetBuildItem;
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
    static final String TLS_CONFIGURATION_NAME = "quarkus.irods.tls-configuration-name";

    /** Name of the TLS registry configuration the Dev Service registers when {@code devservices.tls} is on. */
    static final String TLS_REGISTRY_NAME = "irods-devservices";
    static final String TLS_REGISTRY_PREFIX = "quarkus.tls." + TLS_REGISTRY_NAME + ".";
    /** Build-directory subfolder that holds the generated certificate and key. */
    static final String TLS_DIR_NAME = "irods-devservices";

    /** The dev image has no TLS certificate, so the client must not require TLS. */
    static final String NEGOTIATION_WARNING = "iRODS Dev Service: client-server negotiation set to 'refuse'"
            + " (dev/test only, the dev image has no TLS certificate)";

    private static final Duration REUSE_CHECK_TIMEOUT = Duration.ofSeconds(30);

    /** Containers whose negotiation warning was logged in this JVM. */
    private static final Set<String> WARNED = ConcurrentHashMap.newKeySet();

    private static final Duration DEFAULT_STARTUP_TIMEOUT = Duration.ofSeconds(180);

    private static final ContainerLocator LOCATOR = ContainerLocator.locateContainerWithLabels(
            IrodsContainer.IRODS_PORT, IrodsContainer.DEV_SERVICE_LABEL);

    @BuildStep
    void startIrods(LaunchModeBuildItem launchMode, DockerStatusBuildItem dockerStatus,
            DevServicesComposeProjectBuildItem compose, List<DevServicesSharedNetworkBuildItem> sharedNetwork,
            IrodsBuildTimeConfig config, DevServicesConfig devServicesConfig, OutputTargetBuildItem outputTarget,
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

        // With TLS: the generated certificate pair, written under the application's build directory.
        Path tlsDir = cfg.tls()
                ? IrodsDevCertificate.ensure(outputTarget.getOutputDirectory().resolve(TLS_DIR_NAME))
                : null;

        boolean useSharedNetwork = DevServicesSharedNetworkBuildItem.isSharedNetworkRequired(devServicesConfig,
                sharedNetwork);
        LaunchMode mode = launchMode.getLaunchMode();

        // Reuse a labelled running container if there is one.
        Optional<ContainerAddress> shared = LOCATOR.locateContainer(cfg.serviceName(), cfg.shared(), mode);
        if (shared.isPresent()) {
            ContainerAddress a = shared.get();
            checkReused(a, cfg, tlsDir);
            logTarget(a.getHost(), a.getPort(), cfg.zone());
            Map<String, String> conf = new HashMap<>();
            conf.put(HOST, a.getHost());
            conf.put(PORT, String.valueOf(a.getPort()));
            conf.put(ZONE, cfg.zone());
            conf.put(USERNAME, cfg.username());
            conf.put(PASSWORD, cfg.password());
            conf.putAll(clientTlsConfig(tlsDir));
            if (tlsDir == null) {
                warnNegotiationOnce(a.getId());
            }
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
        clientTlsConfig(tlsDir).forEach((k, v) -> provided.put(k, c -> v));

        result.produce(DevServicesResultBuildItem.owned()
                .feature(FEATURE)
                .serviceName(cfg.serviceName())
                .serviceConfig(cfg)
                .startable(() -> new IrodsContainer(cfg.imageName(), cfg, timeout, compose.getDefaultNetworkId(),
                        useSharedNetwork, tlsDir).withSharedServiceLabel(mode, cfg.serviceName()))
                // Runs once per start of the container. Host, port and zone only: the password stays out of the log.
                .postStartHook(c -> {
                    logTarget(c.appHost(), c.appPort(), cfg.zone());
                    if (tlsDir == null) {
                        warnNegotiationOnce(c.getContainerId());
                    }
                })
                .configProvider(provided)
                .build());
    }

    /**
     * The client settings that depend on TLS. Without TLS: negotiation refuse (the dev image's
     * default policy). With TLS: negotiation require, plus a TLS registry configuration whose only
     * trust is the generated certificate. Host name verification is off in that configuration: the
     * certificate is pinned, so the name adds nothing, and the host the container is reached on
     * (localhost, a Docker host, a network alias) varies.
     */
    static Map<String, String> clientTlsConfig(Path tlsDir) {
        if (tlsDir == null) {
            return Map.of(NEGOTIATION, "refuse");
        }
        return Map.of(
                NEGOTIATION, "require",
                TLS_CONFIGURATION_NAME, TLS_REGISTRY_NAME,
                TLS_REGISTRY_PREFIX + "trust-store.pem.certs",
                tlsDir.resolve(IrodsDevCertificate.CERT_FILE).toAbsolutePath().toString(),
                TLS_REGISTRY_PREFIX + "hostname-verification-algorithm", "NONE");
    }

    /**
     * A dev-mode live reload finds its own container again through the label, so the warning is
     * logged once per container per JVM, not once per build.
     */
    private static void warnNegotiationOnce(String containerId) {
        if (WARNED.add(containerId)) {
            LOG.warn(NEGOTIATION_WARNING);
        }
    }

    /**
     * A reused container may still be in its first-boot setup, or belong to another application with
     * other credentials. Check the marker and a login with the configured credentials (30 s at most)
     * and fail clearly instead of injecting settings that do not work.
     */
    private static void checkReused(ContainerAddress a, IrodsDevServicesConfig cfg, Path tlsDir) {
        IrodsReadyWaitStrategy.MarkerCheck marker = () -> markerExists(a.getId());
        try {
            IrodsReadyWaitStrategy.awaitReady(marker, a.getHost(), a.getPort(), cfg.zone(), cfg.username(),
                    cfg.password(), tlsDir == null ? null : tlsDir.resolve(IrodsDevCertificate.CERT_FILE),
                    REUSE_CHECK_TIMEOUT);
        } catch (RuntimeException e) {
            // No password in the message.
            throw new IllegalStateException("The shared iRODS container " + a.getId() + " (label "
                    + IrodsContainer.DEV_SERVICE_LABEL + "=" + cfg.serviceName() + ") is not ready or does not"
                    + " accept the login " + cfg.username() + "#" + cfg.zone() + ". Stop it, or set a different"
                    + " quarkus.irods.devservices.service-name (or shared=false).", e);
        }
    }

    /** Runs {@code test -f <marker>} in the container through the container engine API. */
    private static boolean markerExists(String containerId) throws Exception {
        DockerClient docker = DockerClientFactory.instance().client();
        String exec = docker.execCreateCmd(containerId)
                .withCmd("test", "-f", IrodsReadyWaitStrategy.MARKER).exec().getId();
        docker.execStartCmd(exec).exec(new ResultCallback.Adapter<>()).awaitCompletion();
        Long code = docker.inspectExecCmd(exec).exec().getExitCodeLong();
        return code != null && code == 0;
    }

    private static void logTarget(String host, int port, String zone) {
        LOG.infof("iRODS Dev Service: server at %s:%d, zone %s", host, port, zone);
    }
}
