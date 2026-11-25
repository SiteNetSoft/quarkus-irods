package org.sitenetsoft.quarkus.irods.client.connection;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.sitenetsoft.quarkus.irods.client.Negotiation;

class NegotiationTest {

    @ParameterizedTest(name = "client {0} x server {1} -> {2}")
    @CsvSource({
            "REQUIRE,   CS_NEG_REQUIRE,   cs_neg_result_kw=CS_NEG_USE_SSL;",
            "REQUIRE,   CS_NEG_DONT_CARE, cs_neg_result_kw=CS_NEG_USE_SSL;",
            "DONT_CARE, CS_NEG_REQUIRE,   cs_neg_result_kw=CS_NEG_USE_SSL;",
            "DONT_CARE, CS_NEG_DONT_CARE, cs_neg_result_kw=CS_NEG_USE_SSL;",
            "REQUIRE,   CS_NEG_REFUSE,    cs_neg_result_kw=CS_NEG_FAILURE;",
            "REFUSE,    CS_NEG_REQUIRE,   cs_neg_result_kw=CS_NEG_FAILURE;",
            "DONT_CARE, CS_NEG_REFUSE,    cs_neg_result_kw=CS_NEG_USE_TCP;",
            "REFUSE,    CS_NEG_DONT_CARE, cs_neg_result_kw=CS_NEG_USE_TCP;",
            "REFUSE,    CS_NEG_REFUSE,    cs_neg_result_kw=CS_NEG_USE_TCP;",
    })
    void resultForEveryClientServerPair(Negotiation client, String server, String expected) {
        assertThat(Negotiation.result(client, server)).isEqualTo(expected);
    }

    @ParameterizedTest
    @CsvSource({ "REQUIRE", "DONT_CARE", "REFUSE" })
    void unknownServerPolicyFails(Negotiation client) {
        // Fail closed: a policy we do not understand never yields a connection.
        assertThat(Negotiation.result(client, "CS_NEG_SOMETHING_NEW")).isEqualTo("cs_neg_result_kw=CS_NEG_FAILURE;");
    }

    @ParameterizedTest
    @CsvSource({ "CS_NEG_REQUIRE", "CS_NEG_DONT_CARE", "CS_NEG_REFUSE" })
    void nullClientPolicyFails(String server) {
        // Fail closed: a missing client policy must never mean "plain TCP allowed".
        assertThat(Negotiation.result(null, server)).isEqualTo("cs_neg_result_kw=CS_NEG_FAILURE;");
    }
}
