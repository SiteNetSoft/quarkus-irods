package org.sitenetsoft.quarkus.irods.client.model;

/**
 * One attribute-value-unit triple of iRODS metadata.
 *
 * @param attribute the attribute name, not blank
 * @param value     the value, not blank
 * @param unit      the unit, or null for none (sent to the server as an empty string)
 */
public record Avu(String attribute, String value, String unit) {

    public Avu {
        if (attribute == null || attribute.isBlank()) {
            throw new IllegalArgumentException("AVU attribute must not be null or blank");
        }
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("AVU value must not be null or blank");
        }
    }

    /** An AVU without a unit. */
    public Avu(String attribute, String value) {
        this(attribute, value, null);
    }
}
