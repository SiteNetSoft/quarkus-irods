package org.sitenetsoft.quarkus.irods.client.testing;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Marks a test class that talks to a real iRODS server in a container (see
 * {@link IrodsServerFixture}). Such tests run in the Gradle task realServerTest, not in test.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Tag("real-server")
@ExtendWith(IrodsServerFixture.class)
public @interface RealServer {
}
