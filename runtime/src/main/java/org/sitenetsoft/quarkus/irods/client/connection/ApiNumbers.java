package org.sitenetsoft.quarkus.irods.client.connection;

/** iRODS API numbers, sent as the intInfo of a RODS_API_REQ header. Values from the iRODS server's apiNumber table. */
public final class ApiNumbers {

    public static final int OBJ_STAT = 633;
    public static final int DATA_OBJ_UNLINK = 615;
    public static final int DATA_OBJ_RENAME = 627;
    public static final int DATA_OBJ_COPY = 696;
    public static final int DATA_OBJ_REPL = 695;
    public static final int DATA_OBJ_CHKSUM = 629;
    public static final int DATA_OBJ_LSEEK = 674;
    public static final int DATA_OBJ_READ = 675;
    public static final int DATA_OBJ_WRITE = 676;
    public static final int REPLICA_OPEN = 20003;
    public static final int REPLICA_CLOSE = 20004;
    public static final int TOUCH = 20007;
    public static final int COLL_CREATE = 681;
    public static final int RM_COLL = 679;
    public static final int MOD_AVU_METADATA = 706;
    public static final int MOD_ACCESS_CONTROL = 707;
    public static final int ATOMIC_APPLY_METADATA_OPERATIONS = 20002;
    public static final int ATOMIC_APPLY_ACL_OPERATIONS = 20005;
    public static final int GENQUERY2 = 10221;
    public static final int SPECIFIC_QUERY = 722;
    public static final int EXEC_MY_RULE = 625;
    public static final int GET_LIMITED_PASSWORD = 726;
    /** The 4.3+ authentication plugin framework endpoint. */
    public static final int AUTHENTICATION = 110000;

    private ApiNumbers() {
    }
}
