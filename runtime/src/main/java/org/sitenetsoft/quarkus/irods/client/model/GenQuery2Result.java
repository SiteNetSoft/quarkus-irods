package org.sitenetsoft.quarkus.irods.client.model;

import java.util.List;

/**
 * The rows of a GenQuery2 query, one list of column values per row, in the order of the
 * query's select list. A column the catalog holds no value for is null. No rows is an empty list.
 *
 * @param rows the result rows
 */
public record GenQuery2Result(List<List<String>> rows) {
}
