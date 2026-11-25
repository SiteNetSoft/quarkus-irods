package org.sitenetsoft.quarkus.irods.deployment.devservices;

import java.util.OptionalInt;

import io.quarkus.runtime.annotations.ConfigGroup;
import io.smallrye.config.WithDefault;

/**
 * Dev Services for iRODS. It starts an iRODS server container in dev and test mode when
 * {@code quarkus.irods.host} is not set.
 */
@ConfigGroup
public interface IrodsDevServicesConfig {

    /** Image used when {@code image-name} is not set. Built locally by {@code devservices-image/build.sh}. */
    String DEFAULT_IMAGE = "ghcr.io/sitenetsoft/quarkus-irods-dev:5.1.0";

    /**
     * Whether Dev Services starts an iRODS server in dev and test mode. It is skipped anyway when
     * {@code quarkus.irods.host} is set or no container runtime is available.
     */
    @WithDefault("true")
    boolean enabled();

    /**
     * The iRODS server image. The default image is not published yet: it must exist locally
     * (run {@code devservices-image/build.sh 5.1.0}) and is never pulled. Any other image is pulled
     * as usual.
     */
    @WithDefault(DEFAULT_IMAGE)
    String imageName();

    /** Fixed host port for the server. Unset: a random free port. */
    OptionalInt port();

    /** Zone of the server and of the injected client. */
    @WithDefault("tempZone")
    String zone();

    /** User of the injected client. */
    @WithDefault("rods")
    String username();

    /** Password of the injected client. Never logged. */
    @WithDefault("rods")
    String password();

    /**
     * Whether the container is shared between applications in dev mode. A shared container is
     * found through the {@code quarkus-dev-service-irods} label.
     */
    @WithDefault("true")
    boolean shared();

    /** Value of the {@code quarkus-dev-service-irods} label, used to find a shared container. */
    @WithDefault("irods")
    String serviceName();

    /**
     * Whether the server requires TLS. The Dev Service then generates a self-signed certificate for
     * {@code localhost} in {@code <build dir>/irods-devservices/}, mounts it read-only into the
     * container, registers the TLS registry configuration {@code irods-devservices} (the certificate
     * is the only trust) and injects {@code quarkus.irods.tls-configuration-name=irods-devservices}
     * and {@code quarkus.irods.negotiation=require}. Needs a dev image that honours
     * {@code IRODS_TLS_CERT} and {@code IRODS_TLS_KEY} (the images of devservices-image/build.sh).
     * The certificate is for development and tests only.
     */
    @WithDefault("false")
    boolean tls();
}
