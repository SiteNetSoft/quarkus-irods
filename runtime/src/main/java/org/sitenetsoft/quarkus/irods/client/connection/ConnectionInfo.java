package org.sitenetsoft.quarkus.irods.client.connection;

/**
 * What is known about one connection: who it acts for, the server's version, and whether it is
 * encrypted and logged in. Filled in by the handshake and authentication (same package); read
 * by anyone. Fields are volatile because they are written on the connection's event loop and
 * may be read from any thread.
 */
public final class ConnectionInfo {

    private volatile String clientUser;
    private volatile String clientZone;
    private volatile String proxyUser;
    private volatile String proxyZone;
    private volatile String relVersion;
    private volatile String apiVersion;
    private volatile boolean secure;
    private volatile boolean loggedIn;
    private volatile String sessionSignature;

    ConnectionInfo() {
    }

    public String clientUser() {
        return clientUser;
    }

    public String clientZone() {
        return clientZone;
    }

    public String proxyUser() {
        return proxyUser;
    }

    public String proxyZone() {
        return proxyZone;
    }

    /** The server's release version, e.g. "rods4.3.2". */
    public String relVersion() {
        return relVersion;
    }

    public String apiVersion() {
        return apiVersion;
    }

    /** True once the socket runs over TLS. */
    public boolean secure() {
        return secure;
    }

    public boolean loggedIn() {
        return loggedIn;
    }

    /** Hex of the first 16 bytes of the native-auth challenge; null until native auth ran. */
    public String sessionSignature() {
        return sessionSignature;
    }

    void setClientUser(String clientUser) {
        this.clientUser = clientUser;
    }

    void setClientZone(String clientZone) {
        this.clientZone = clientZone;
    }

    void setProxyUser(String proxyUser) {
        this.proxyUser = proxyUser;
    }

    void setProxyZone(String proxyZone) {
        this.proxyZone = proxyZone;
    }

    void setRelVersion(String relVersion) {
        this.relVersion = relVersion;
    }

    void setApiVersion(String apiVersion) {
        this.apiVersion = apiVersion;
    }

    void setSecure(boolean secure) {
        this.secure = secure;
    }

    void setLoggedIn(boolean loggedIn) {
        this.loggedIn = loggedIn;
    }

    void setSessionSignature(String sessionSignature) {
        this.sessionSignature = sessionSignature;
    }
}
