package org.sitenetsoft.quarkus.irods.deployment.devservices;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.OptionalInt;

import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import com.github.dockerjava.api.exception.NotFoundException;

import io.quarkus.deployment.builditem.Startable;
import io.quarkus.devservices.common.ConfigureUtil;
import io.quarkus.runtime.LaunchMode;

/** The iRODS Dev Service container. The Dev Services framework starts and closes it. */
final class IrodsContainer extends GenericContainer<IrodsContainer> implements Startable {

    /** Label that marks the container as the iRODS Dev Service. */
    static final String DEV_SERVICE_LABEL = "quarkus-dev-service-irods";
    /** The iRODS server port inside the container. */
    static final int IRODS_PORT = 1247;

    private final String image;
    private final boolean localOnly;
    private final boolean useSharedNetwork;
    private final String hostName;

    /** Where the TLS directory is mounted (read-only) in the container. */
    static final String TLS_MOUNT = "/irods-tls";

    /**
     * @param tlsDir directory with the server certificate and key ({@link IrodsDevCertificate}) when
     *        the server must require TLS; null = plain TCP
     */
    IrodsContainer(String image, IrodsDevServicesConfig cfg, Duration startupTimeout, String defaultNetworkId,
            boolean useSharedNetwork, Path tlsDir) {
        super(DockerImageName.parse(image));
        this.image = image;
        // The default image is not published: use the local one and never pull it.
        this.localOnly = image.equals(IrodsDevServicesConfig.DEFAULT_IMAGE);
        this.useSharedNetwork = useSharedNetwork;
        this.hostName = ConfigureUtil.configureNetwork(this, defaultNetworkId, useSharedNetwork, "irods");
        if (localOnly) {
            withImagePullPolicy(name -> false);
        }
        withExposedPorts(IRODS_PORT);
        OptionalInt fixed = cfg.port();
        if (fixed.isPresent()) {
            // "hostPort:containerPort"
            setPortBindings(List.of(fixed.getAsInt() + ":" + IRODS_PORT));
        }
        if (tlsDir != null) {
            // The image's entrypoint copies the pair to its own place and switches the server to
            // CS_NEG_REQUIRE when it sees these two variables.
            withFileSystemBind(tlsDir.toString(), TLS_MOUNT, BindMode.READ_ONLY);
            withEnv("IRODS_TLS_CERT", TLS_MOUNT + "/" + IrodsDevCertificate.CERT_FILE);
            withEnv("IRODS_TLS_KEY", TLS_MOUNT + "/" + IrodsDevCertificate.KEY_FILE);
        }
        Path trustCert = tlsDir == null ? null : tlsDir.resolve(IrodsDevCertificate.CERT_FILE);
        waitingFor(new IrodsReadyWaitStrategy(cfg.zone(), cfg.username(), cfg.password(), trustCert)
                .withStartupTimeout(startupTimeout));
    }

    /** Fails with a clear message when the local-only default image has not been built. */
    @Override
    public void start() {
        if (localOnly) {
            try {
                DockerClientFactory.instance().client().inspectImageCmd(image).exec();
            } catch (NotFoundException e) {
                throw new IllegalStateException("The iRODS dev image " + image + " is not available locally and is"
                        + " never pulled. Build it with: devservices-image/build.sh 5.1.0"
                        + " (or set quarkus.irods.devservices.image-name)", e);
            }
        }
        super.start();
    }

    IrodsContainer withSharedServiceLabel(LaunchMode launchMode, String serviceName) {
        return ConfigureUtil.configureSharedServiceLabel(this, launchMode, DEV_SERVICE_LABEL, serviceName);
    }

    /** The host the application connects to. */
    String appHost() {
        return useSharedNetwork ? hostName : getHost();
    }

    /** The port the application connects to. */
    int appPort() {
        return useSharedNetwork ? IRODS_PORT : getMappedPort(IRODS_PORT);
    }

    @Override
    public String getConnectionInfo() {
        return appHost() + ":" + appPort();
    }

    @Override
    public void close() {
        super.close();
    }
}
