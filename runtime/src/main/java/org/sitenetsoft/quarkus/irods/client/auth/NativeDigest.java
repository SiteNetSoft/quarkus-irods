package org.sitenetsoft.quarkus.irods.client.auth;

// Adapted from irods4j NativeAuthPlugin.java (BSD-3-Clause)

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.HexFormat;

/**
 * The arithmetic of iRODS native authentication. The password itself is never sent: the server
 * sends a random 64 character challenge, and the client answers with
 * {@code base64(md5(challenge + password))}, which the server recomputes from the stored password.
 */
final class NativeDigest {

    /** The server's challenge is padded or cut to this many characters. */
    private static final int CHALLENGE_LEN = 64;
    /** The password is padded or cut to this many characters. */
    private static final int MAX_PASSWORD_LEN = 50;

    private NativeDigest() {
    }

    /** The response to {@code challenge} for {@code userName}; the anonymous user has no password, so it is left out. */
    static String digest(String challenge, String userName, String password) {
        // Like the C++ server: the challenge and the password each sit in a fixed-size buffer,
        // padded with zero characters.
        String input = padOrCut(challenge, CHALLENGE_LEN);
        if (!"anonymous".equals(userName)) {
            input += padOrCut(password, MAX_PASSWORD_LEN);
        }
        byte[] md5;
        try {
            md5 = MessageDigest.getInstance("MD5").digest(input.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("MD5 is required by the iRODS protocol", e);
        }
        // The server treats the response as a C string, so a zero byte would end it early:
        // the protocol sends such bytes as 1 instead.
        for (int i = 0; i < md5.length; i++) {
            if (md5[i] == 0) {
                md5[i] = 1;
            }
        }
        return Base64.getEncoder().encodeToString(md5);
    }

    /** Hex of the first 16 bytes of the (padded) challenge; both sides use it to identify the session. */
    static String sessionSignature(String challenge) {
        byte[] first16 = padOrCut(challenge, CHALLENGE_LEN).substring(0, 16).getBytes(StandardCharsets.UTF_8);
        return HexFormat.of().formatHex(first16, 0, 16);
    }

    /** Java's equivalent of std::string::resize(n, '\0'). */
    private static String padOrCut(String s, int length) {
        if (s.length() >= length) {
            return s.substring(0, length);
        }
        return s + "\0".repeat(length - s.length());
    }
}
