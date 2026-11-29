package org.sitenetsoft.quarkus.irods.client.model;

/**
 * @param recursive also list everything below the sub-collections
 * @param pageSize how many catalog rows to ask for per request, 1 or more
 */
public record ListOptions(boolean recursive, int pageSize) {

    public static ListOptions defaults() {
        return new ListOptions(false, 1000);
    }
}
