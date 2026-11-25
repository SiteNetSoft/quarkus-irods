package org.sitenetsoft.quarkus.irods.client.model;

import java.util.Map;

/**
 * @param outputs the requested output variables ("*out") and their values; holds exactly the
 *        requested names
 * @param stdout what the rule wrote with writeLine('stdout', ...) / writeString; empty if nothing
 * @param stderr what the rule wrote to stderr; empty if nothing
 */
public record RuleResult(Map<String, String> outputs, String stdout, String stderr) {

    public RuleResult {
        outputs = Map.copyOf(outputs);
    }
}
