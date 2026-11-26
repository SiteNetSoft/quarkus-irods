package org.sitenetsoft.quarkus.irods.client.internal;

import org.irods.irods4j.low_level.api.IRODSKeywords;

/**
 * The iRODS keyword names (the keys of a KeyValPair_PI) this client uses, re-exported from
 * irods4j so the rest of the code does not depend on irods4j's class for them.
 */
public final class Keywords {

    public static final String FORCE_FLAG = IRODSKeywords.FORCE_FLAG;
    /** "forceChksum": recompute a checksum the catalog already has. NOT forceFlag, which checksum ignores. */
    public static final String FORCE_CHKSUM = IRODSKeywords.FORCE_CHKSUM;
    public static final String RESC_NAME = IRODSKeywords.RESC_NAME;
    public static final String DEST_RESC_NAME = IRODSKeywords.DEST_RESC_NAME;
    /**
     * "defRescName": the resource a create should use when the call names none. A default, not
     * a target: the server's create policy may override it, and for an object that already has a
     * replica the server writes that replica instead of adding one (unlike rescName/destRescName).
     * The icommands send irods_default_resource this way.
     */
    public static final String DEF_RESC_NAME = IRODSKeywords.DEF_RESC_NAME;
    public static final String REPL_NUM = IRODSKeywords.REPL_NUM;
    public static final String REPLICA_TOKEN = IRODSKeywords.REPLICA_TOKEN;
    public static final String RECURSIVE_OPR = IRODSKeywords.RECURSIVE_OPR;
    public static final String VERIFY_CHKSUM = IRODSKeywords.VERIFY_CHKSUM;
    /** "instance_name": which rule engine plugin instance runs a rule. */
    public static final String INSTANCE_NAME = IRODSKeywords.INSTANCE_NAME;

    private Keywords() {
    }
}
