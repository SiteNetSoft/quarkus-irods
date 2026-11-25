package org.sitenetsoft.quarkus.irods.client.internal;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.irods.irods4j.low_level.protocol.packing_instructions.RErrMsg_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.RError_PI;
import org.sitenetsoft.quarkus.irods.client.IrodsAuthenticationException;
import org.sitenetsoft.quarkus.irods.client.IrodsConnectionException;
import org.sitenetsoft.quarkus.irods.client.IrodsException;
import org.sitenetsoft.quarkus.irods.client.IrodsNotFoundException;
import org.sitenetsoft.quarkus.irods.client.IrodsPermissionException;

/**
 * Turns iRODS error codes into exceptions.
 * <p>
 * iRODS error codes are negative multiples of 1000 (for example CAT_NO_ACCESS_PERMISSION =
 * -818000). The server may add a "sub-errno" in the last three digits, usually a Unix errno:
 * -818002 is CAT_NO_ACCESS_PERMISSION with errno 2. So the base code, used for the name and the
 * exception type, is {@code code - (code % 1000)}; the exception keeps the full code.
 */
public final class ErrorMapping {

    /** Code value to constant name, read once from irods4j's IRODSErrorCodes. */
    private static final Map<Integer, String> NAMES = scanNames();

    private static final Set<Integer> NOT_FOUND = Set.of(
            IRODSErrorCodes.CAT_NO_ROWS_FOUND,        // -808000
            IRODSErrorCodes.OBJ_PATH_DOES_NOT_EXIST,  // -358000
            IRODSErrorCodes.USER_FILE_DOES_NOT_EXIST, // -310000
            IRODSErrorCodes.CAT_UNKNOWN_COLLECTION,   // -814000
            IRODSErrorCodes.CAT_UNKNOWN_FILE);        // -817000

    private static final Set<Integer> PERMISSION = Set.of(
            IRODSErrorCodes.CAT_NO_ACCESS_PERMISSION); // -818000

    private static final Set<Integer> AUTHENTICATION = Set.of(
            IRODSErrorCodes.CAT_INVALID_AUTHENTICATION, // -826000
            IRODSErrorCodes.CAT_INVALID_USER,           // -827000
            IRODSErrorCodes.CAT_PASSWORD_EXPIRED,       // -840000
            IRODSErrorCodes.PAM_AUTH_PASSWORD_FAILED);  // -993000

    /**
     * Codes after which the byte stream can no longer be trusted, so the connection must be
     * dropped: every SYS_SOCK_* and SYS_HEADER_* code in IRODSErrorCodes, plus the two
     * message-body read errors (the server could not read what we sent, so the two sides may
     * disagree about where the next message starts).
     */
    private static final Set<Integer> CONNECTION_FATAL = Set.of(
            IRODSErrorCodes.SYS_SOCK_OPEN_ERR,           // -1000
            IRODSErrorCodes.SYS_SOCK_LISTEN_ERR,         // -1100
            IRODSErrorCodes.SYS_SOCK_BIND_ERR,           // -2000
            IRODSErrorCodes.SYS_SOCK_ACCEPT_ERR,         // -3000
            IRODSErrorCodes.SYS_HEADER_READ_LEN_ERR,     // -4000
            IRODSErrorCodes.SYS_HEADER_WRITE_LEN_ERR,    // -5000
            IRODSErrorCodes.SYS_HEADER_TYPE_LEN_ERR,     // -6000
            IRODSErrorCodes.SYS_READ_MSG_BODY_INPUT_ERR, // -11000
            IRODSErrorCodes.SYS_READ_MSG_BODY_LEN_ERR,   // -91000
            IRODSErrorCodes.SYS_SOCK_READ_TIMEDOUT,      // -115000
            IRODSErrorCodes.SYS_SOCK_READ_ERR,           // -116000
            IRODSErrorCodes.SYS_SOCK_SELECT_ERR,         // -155000
            IRODSErrorCodes.SYS_SOCK_WRITE_ERR,          // -161000
            IRODSErrorCodes.SYS_SOCK_CONNECT_ERR);       // -162000

    private ErrorMapping() {
    }

    /** The code without its sub-errno, e.g. -818002 -> -818000. */
    static int baseCode(int code) {
        return code - (code % 1000);
    }

    /**
     * The symbolic name of a code, or "UNKNOWN". The exact value is tried first (a few
     * constants, like SYS_SOCK_LISTEN_ERR = -1100, are not multiples of 1000), then the base.
     */
    public static String codeName(int code) {
        String name = NAMES.get(code);
        if (name == null) {
            name = NAMES.get(baseCode(code));
        }
        return name == null ? "UNKNOWN" : name;
    }

    /** True if, after this error, the connection must not be used again. */
    public static boolean isConnectionFatal(int code) {
        return CONNECTION_FATAL.contains(code) || CONNECTION_FATAL.contains(baseCode(code));
    }

    /**
     * Builds the exception for a negative status. {@code err} is the reply's RError_PI section
     * and may be null; its messages become {@link IrodsException#serverMessages()}.
     */
    public static IrodsException toException(int code, RError_PI err) {
        String name = codeName(code);
        List<String> messages = serverMessages(err);
        String message = name + " (" + code + ")" + (messages.isEmpty() ? "" : ": " + String.join("; ", messages));
        int base = baseCode(code);
        if (NOT_FOUND.contains(base)) {
            return new IrodsNotFoundException(code, name, message, messages);
        }
        if (PERMISSION.contains(base)) {
            return new IrodsPermissionException(code, name, message, messages);
        }
        if (AUTHENTICATION.contains(base)) {
            return new IrodsAuthenticationException(code, name, message, messages);
        }
        if (isConnectionFatal(code)) {
            return new IrodsConnectionException(code, name, message, messages);
        }
        return new IrodsException(code, name, message, messages);
    }

    private static List<String> serverMessages(RError_PI err) {
        if (err == null || err.RErrMsg_PI == null) {
            return List.of();
        }
        List<String> out = new ArrayList<>();
        for (RErrMsg_PI m : err.RErrMsg_PI) {
            if (m != null && m.msg != null) {
                out.add(m.msg);
            }
        }
        return out;
    }

    /** Reads every public static final int field of IRODSErrorCodes; on duplicates the first wins. */
    private static Map<Integer, String> scanNames() {
        Map<Integer, String> names = new HashMap<>();
        for (Field f : IRODSErrorCodes.class.getFields()) {
            int mod = f.getModifiers();
            if (Modifier.isStatic(mod) && Modifier.isFinal(mod) && f.getType() == int.class) {
                try {
                    names.putIfAbsent(f.getInt(null), f.getName());
                } catch (IllegalAccessException e) {
                    throw new IllegalStateException("Cannot read IRODSErrorCodes." + f.getName(), e);
                }
            }
        }
        return Collections.unmodifiableMap(names);
    }
}
