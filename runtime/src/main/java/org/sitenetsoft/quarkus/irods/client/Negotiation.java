// Adapted from irods4j IRODSApi.java (BSD-3-Clause): the decision table of clientServerNegotiation.
package org.sitenetsoft.quarkus.irods.client;

/**
 * The client's TLS policy for iRODS client-server negotiation. The server states its own policy
 * (CS_NEG_REQUIRE, CS_NEG_DONT_CARE or CS_NEG_REFUSE); {@link #result} combines the two into
 * the answer the client sends back.
 */
public enum Negotiation {
    /** TLS or no connection. The default in this extension. */
    REQUIRE,
    /** TLS if the server wants or allows it, plain TCP if the server refuses TLS. */
    DONT_CARE,
    /** Plain TCP or no connection. */
    REFUSE;

    public static final String USE_SSL = "cs_neg_result_kw=CS_NEG_USE_SSL;";
    public static final String USE_TCP = "cs_neg_result_kw=CS_NEG_USE_TCP;";
    public static final String FAILURE = "cs_neg_result_kw=CS_NEG_FAILURE;";

    /**
     * The negotiation result for this client policy and the server's policy string. TLS is
     * chosen whenever one side requires it and the other does not refuse it, or both don't care.
     * A missing client policy or a server policy we do not recognise fails (fail closed).
     */
    public static String result(Negotiation client, String serverPolicy) {
        if (client == null || serverPolicy == null) {
            return FAILURE;
        }
        switch (serverPolicy) {
            case "CS_NEG_REQUIRE":
                return client == REFUSE ? FAILURE : USE_SSL;
            case "CS_NEG_DONT_CARE":
                return client == REFUSE ? USE_TCP : USE_SSL;
            case "CS_NEG_REFUSE":
                return client == REQUIRE ? FAILURE : USE_TCP;
            default:
                return FAILURE;
        }
    }
}
