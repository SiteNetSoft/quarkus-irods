package org.sitenetsoft.quarkus.irods.client.model;

/**
 * One attribute-value-unit triple of iRODS metadata.
 *
 * @param attribute the attribute name; must not be blank when written
 * @param value     the value; must not be blank when written
 * @param unit      the unit, or null for none (sent to the server as an empty string)
 */
public record Avu(String attribute, String value, String unit) {

    // No checks here: the same record carries AVUs read from a catalog that other tools wrote
    // (empty or blank values are possible there). The client validates AVUs it writes.

    /** An AVU without a unit. */
    public Avu(String attribute, String value) {
        this(attribute, value, null);
    }
}
