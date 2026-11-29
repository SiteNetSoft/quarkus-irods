package org.sitenetsoft.quarkus.irods.client.model;

/**
 * @param zone the zone to run the query in, or null for the zone of the connected server
 * @param pageSize how many rows {@code queryStream} asks for per request, 1 or more
 */
public record QueryOptions(String zone, int pageSize) {

    public static QueryOptions defaults() {
        return new QueryOptions(null, 1000);
    }
}
