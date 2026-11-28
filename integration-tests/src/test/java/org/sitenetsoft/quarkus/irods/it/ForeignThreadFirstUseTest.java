package org.sitenetsoft.quarkus.irods.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.IrodsClient;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;

/**
 * The first call on the client may come from a thread whose context class loader is the JVM's system
 * class loader, as a ForkJoinPool common-pool worker has (CompletableFuture.runAsync). In test and dev
 * mode that loader holds its own copy of the CDI API. The client must still be created.
 *
 * <p>The profile gives this class its own application, so no other test has created the beans first.
 */
@QuarkusTest
@TestProfile(ForeignThreadFirstUseTest.OwnApplication.class)
public class ForeignThreadFirstUseTest {

    public static class OwnApplication implements QuarkusTestProfile {
    }

    @Inject
    IrodsClient client;

    @Test
    void firstUseFromAThreadWithTheSystemClassLoader() throws Exception {
        AtomicReference<IrodsClientOptions> options = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                options.set(client.options());
            } catch (Throwable e) {
                failure.set(e);
            }
        });
        t.setContextClassLoader(ClassLoader.getSystemClassLoader());
        t.start();
        t.join();

        assertThat(failure.get()).isNull();
        assertThat(options.get().zone()).isEqualTo("tempZone");
    }
}
