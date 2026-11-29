package org.sitenetsoft.quarkus.irods.deployment;

import org.sitenetsoft.quarkus.irods.runtime.ConfigAuthenticator;
import org.sitenetsoft.quarkus.irods.runtime.IrodsClientProducer;

import java.util.List;
import java.util.stream.Stream;

import org.jboss.jandex.ClassInfo;
import org.jboss.jandex.DotName;

import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.Capabilities;
import io.quarkus.deployment.Capability;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import io.quarkus.deployment.builditem.IndexDependencyBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import io.quarkus.deployment.builditem.nativeimage.RuntimeInitializedClassBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ServiceProviderBuildItem;
import io.quarkus.deployment.builditem.ExtensionSslNativeSupportBuildItem;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.smallrye.health.deployment.spi.HealthBuildItem;

/** Build steps for the quarkus-irods extension. */
class IrodsProcessor {

    static final String FEATURE = "irods";

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem(FEATURE);
    }

    /**
     * The client upgrades the connection to TLS (Vert.x NetClient), so a native executable needs
     * SSL support. Without this item Quarkus leaves SSL out of the image unless another extension asks.
     */
    @BuildStep
    ExtensionSslNativeSupportBuildItem sslNativeSupport() {
        return new ExtensionSslNativeSupportBuildItem(FEATURE);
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

    // ---- Native image ----------------------------------------------------------------------

    // irods4j packages whose classes are (de)serialised by Jackson or found by name at run time.
    private static final String PACKING_INSTRUCTIONS = "org.irods.irods4j.low_level.protocol.packing_instructions";
    private static final String LOW_LEVEL_UTIL = "org.irods.irods4j.low_level.util";
    private static final String ERROR_CODES = "org.irods.irods4j.low_level.api.IRODSErrorCodes";

    /** Puts the irods4j jar in the Jandex index, so the next step can list its classes. */
    @BuildStep
    IndexDependencyBuildItem indexIrods4j() {
        return new IndexDependencyBuildItem("org.irods", "irods4j");
    }

    /**
     * Registers for reflection every packing-instruction class (the XML wire format is bound to them
     * by Jackson, and MsParam_PI_Deserializer loads them by name) and the (de)serialisers in the
     * util package. IRODSErrorCodes is read field by field to turn a code into its name.
     */
    @BuildStep
    void registerIrods4jForReflection(CombinedIndexBuildItem index, BuildProducer<ReflectiveClassBuildItem> reflective) {
        List<String> names = Stream.of(PACKING_INSTRUCTIONS, LOW_LEVEL_UTIL)
                .flatMap(pkg -> index.getIndex().getKnownClasses().stream()
                        .map(ClassInfo::name).map(DotName::toString)
                        // A package, not a prefix: skip sub-packages and similarly named neighbours.
                        .filter(n -> n.startsWith(pkg + ".") && n.indexOf('.', pkg.length() + 1) < 0))
                .distinct()
                .toList();
        reflective.produce(ReflectiveClassBuildItem.builder(names).methods().fields().build());
        reflective.produce(ReflectiveClassBuildItem.builder(ERROR_CODES).fields().build());
    }

    /**
     * Keeps the ServiceLoader files native-image would otherwise not see: Woodstox for the StAX
     * factories that Jackson XML asks for, and the XmlFactory registration of Jackson itself.
     */
    @BuildStep
    void keepXmlServiceProviders(BuildProducer<ServiceProviderBuildItem> providers) {
        providers.produce(ServiceProviderBuildItem.allProvidersFromClassPath("javax.xml.stream.XMLInputFactory"));
        providers.produce(ServiceProviderBuildItem.allProvidersFromClassPath("javax.xml.stream.XMLOutputFactory"));
        providers.produce(ServiceProviderBuildItem.allProvidersFromClassPath("javax.xml.stream.XMLEventFactory"));
        providers.produce(new ServiceProviderBuildItem("com.fasterxml.jackson.core.JsonFactory",
                "com.fasterxml.jackson.dataformat.xml.XmlFactory"));
    }

    /**
     * Handshake keeps a static SecureRandom (the TLS shared secret). native-image refuses a seeded
     * Random in the image heap, so the class is initialised at run time, not at build time.
     */
    @BuildStep
    RuntimeInitializedClassBuildItem handshakeRandom() {
        return new RuntimeInitializedClassBuildItem("org.sitenetsoft.quarkus.irods.client.connection.Handshake");
    }
}
