package org.sitenetsoft.quarkus.irods.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.builder.BuildChainBuilder;
import io.quarkus.builder.BuildContext;
import io.quarkus.builder.BuildStep;
import io.quarkus.builder.item.SimpleBuildItem;
import io.quarkus.deployment.builditem.ExtensionSslNativeSupportBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ServiceProviderBuildItem;
import io.quarkus.test.QuarkusUnitTest;

/**
 * Checks what the extension tells the native-image builder: the irods4j packing instructions and
 * utility (de)serialisers are registered for reflection, and the XML service providers are kept.
 * Records the build items in a test-only final step; the real native run is the integration test.
 */
class NativeRegistrationTest {

    /** Marker produced by the recording step so the build chain runs it. */
    static final class Recorded extends SimpleBuildItem {
    }

    // The build step runs in the augmentation class loader, so it cannot share statics with the test
    // class: it hands its findings over through system properties (one entry per line).
    static final String REFLECTIVE_KEY = "irods.nativeRegistrationTest.reflective";
    static final String PROVIDERS_KEY = "irods.nativeRegistrationTest.providers";
    static final String SSL_KEY = "irods.nativeRegistrationTest.ssl";

    @RegisterExtension
    static final QuarkusUnitTest app = new QuarkusUnitTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.irods.devservices.enabled", "false")
            .addBuildChainCustomizer(NativeRegistrationTest::record);

    static void record(BuildChainBuilder chain) {
        chain.addBuildStep(new BuildStep() {
            @Override
            public void execute(BuildContext context) {
                // One line per item: "<fields>|<methods>|<class name>" and "<descriptor file>".
                System.setProperty(REFLECTIVE_KEY, context.consumeMulti(ReflectiveClassBuildItem.class).stream()
                        .flatMap(i -> i.getClassNames().stream()
                                .map(n -> i.isFields() + "|" + i.isMethods() + "|" + n))
                        .collect(Collectors.joining("\n")));
                System.setProperty(PROVIDERS_KEY, context.consumeMulti(ServiceProviderBuildItem.class).stream()
                        .map(ServiceProviderBuildItem::serviceDescriptorFile)
                        .collect(Collectors.joining("\n")));
                System.setProperty(SSL_KEY, context.consumeMulti(ExtensionSslNativeSupportBuildItem.class).stream()
                        .map(ExtensionSslNativeSupportBuildItem::getExtension)
                        .collect(Collectors.joining("\n")));
                context.produce(new Recorded());
            }
        }).consumes(ReflectiveClassBuildItem.class).consumes(ServiceProviderBuildItem.class)
                .consumes(ExtensionSslNativeSupportBuildItem.class)
                .produces(Recorded.class).build();
        chain.addFinal(Recorded.class);
    }

    private static List<String> lines(String key) {
        return System.getProperty(key, "").lines().toList();
    }

    private static final String PI = "org.irods.irods4j.low_level.protocol.packing_instructions.";

    @Test
    void packingInstructionsAreRegisteredWithFieldsAndMethods() {
        List<String> reflective = lines(REFLECTIVE_KEY);
        assertThat(reflective).contains(
                "true|true|" + PI + "StartupPack_PI",
                "true|true|" + PI + "ExecCmdOut_PI",
                // The MsParam_PI deserialiser loads packing instructions by name; the util package is registered too.
                "true|true|org.irods.irods4j.low_level.util.MsParam_PI_Deserializer");
        // Only classes directly in the two packages: nothing from a sub-package or a neighbour.
        assertThat(reflective).filteredOn(l -> l.contains("|org.irods.irods4j."))
                .filteredOn(l -> !l.endsWith("IRODSErrorCodes"))
                .allSatisfy(l -> assertThat(l).matches("true\\|true\\|org\\.irods\\.irods4j\\.low_level\\."
                        + "(protocol\\.packing_instructions|util)\\.[^.]+"));
    }

    @Test
    void errorCodeNamesCanBeFound() {
        assertThat(lines(REFLECTIVE_KEY)).anyMatch(l -> l.startsWith("true|")
                && l.endsWith("|org.irods.irods4j.low_level.api.IRODSErrorCodes"));
    }

    /** TLS upgrade at run time: the native image must include SSL support. */
    @Test
    void sslSupportIsRequestedForNative() {
        assertThat(lines(SSL_KEY)).contains("irods");
    }

    @Test
    void xmlServiceProvidersAreKept() {
        assertThat(lines(PROVIDERS_KEY)).contains(
                "META-INF/services/javax.xml.stream.XMLInputFactory",
                "META-INF/services/javax.xml.stream.XMLOutputFactory",
                "META-INF/services/javax.xml.stream.XMLEventFactory",
                "META-INF/services/com.fasterxml.jackson.core.JsonFactory");
    }
}
