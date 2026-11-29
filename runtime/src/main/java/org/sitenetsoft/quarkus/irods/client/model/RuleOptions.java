package org.sitenetsoft.quarkus.irods.client.model;

/**
 * @param ruleEngineInstance the rule engine plugin instance that runs the rule. Naming one is
 *        important: without it the server returns no error information for a failing rule.
 */
public record RuleOptions(String ruleEngineInstance) {

    /** The instance name of the built-in iRODS rule language engine. */
    public static final String IRODS_RULE_LANGUAGE = "irods_rule_engine_plugin-irods_rule_language-instance";

    public RuleOptions {
        if (ruleEngineInstance == null || ruleEngineInstance.isBlank()) {
            throw new IllegalArgumentException("ruleEngineInstance must not be blank");
        }
    }

    public static RuleOptions defaults() {
        return new RuleOptions(IRODS_RULE_LANGUAGE);
    }
}
