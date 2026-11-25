package org.sitenetsoft.quarkus.irods.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.test.QuarkusUnitTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Starts an empty app and checks the "irods" feature is listed in the startup log. */
class ExtensionLoadsTest {

    @RegisterExtension
    static final QuarkusUnitTest app = new QuarkusUnitTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.irods.devservices.enabled", "false")
            .setLogRecordPredicate(record -> record.getMessage() != null
                    && record.getMessage().contains("Installed features"))
            .assertLogRecords(records -> assertThat(records)
                    .anySatisfy(r -> assertThat(String.valueOf(r.getParameters()[0])).contains("irods")));

    @Test
    void featureIsInstalled() {
        // Assertions run in assertLogRecords after startup; reaching here means the app started.
    }
}
