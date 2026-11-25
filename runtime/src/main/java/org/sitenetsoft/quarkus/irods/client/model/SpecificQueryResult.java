package org.sitenetsoft.quarkus.irods.client.model;

import java.util.List;

/**
 * The rows of a specific query, one list of column values per row. No rows is an empty list.
 *
 * @param rows the result rows
 */
public record SpecificQueryResult(List<List<String>> rows) {
}
