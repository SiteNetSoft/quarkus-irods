package org.sitenetsoft.quarkus.irods.it;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;

import java.util.Map;
import java.util.Random;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import io.quarkus.test.junit.QuarkusTest;
import io.restassured.http.ContentType;

/**
 * One REST-assured test per endpoint of {@link IrodsTestResource}, so every typed client call runs
 * at least once through CDI. The iRODS server is the Dev Service container.
 * Also the base of the native-image run (IrodsResourceIT).
 */
@QuarkusTest
public class IrodsResourceTest {

    private static final String HOME = "/tempZone/home/rods";

    /** A collection no other test touches; the name is unique per call so reruns on a reused server work. */
    private static String freshDir() {
        String dir = HOME + "/it-" + UUID.randomUUID();
        given().queryParam("path", dir).post("/irods/collections").then().statusCode(204);
        return dir;
    }

    private static void put(String path, byte[] body) {
        given().queryParam("path", path).contentType(ContentType.BINARY).body(body)
                .put("/irods/objects").then().statusCode(200);
    }

    private static byte[] get(String path) {
        return given().queryParam("path", path).get("/irods/objects").then().statusCode(200).extract().asByteArray();
    }

    @Test
    void eightMebibytesRoundTrip() {
        String dir = freshDir();
        byte[] data = new byte[8 * 1024 * 1024];
        new Random(42).nextBytes(data);
        given().queryParam("path", dir + "/big.bin").contentType(ContentType.BINARY).body(data)
                .put("/irods/objects").then().statusCode(200)
                .body("bytesWritten", equalTo(data.length));
        assertThat(get(dir + "/big.bin")).isEqualTo(data);
    }

    @Test
    void parallelWrite() {
        String dir = freshDir();
        byte[] data = new byte[3 * 1024 * 1024 + 17];
        new Random(7).nextBytes(data);
        given().queryParam("path", dir + "/par.bin").queryParam("streams", 3)
                .contentType(ContentType.BINARY).body(data)
                .put("/irods/objects/parallel").then().statusCode(200)
                .body("bytesWritten", equalTo(data.length));
        assertThat(get(dir + "/par.bin")).isEqualTo(data);
    }

    @Test
    void deleteRemovesTheObject() {
        String dir = freshDir();
        put(dir + "/gone.txt", "x".getBytes());
        given().queryParam("path", dir + "/gone.txt").delete("/irods/objects").then().statusCode(204);
        given().queryParam("path", dir + "/gone.txt").get("/irods/stat").then().statusCode(500);
    }

    @Test
    void listShowsTheObjects() {
        String dir = freshDir();
        put(dir + "/a.txt", "a".getBytes());
        given().queryParam("path", dir).get("/irods/list").then().statusCode(200)
                .body("path", contains(dir + "/a.txt"));
    }

    @Test
    void queryFindsTheObject() {
        String dir = freshDir();
        put(dir + "/q.txt", "q".getBytes());
        given().queryParam("q", "SELECT DATA_NAME WHERE COLL_NAME = '" + dir + "'")
                .get("/irods/query").then().statusCode(200)
                .body("rows[0][0]", equalTo("q.txt"));
    }

    @Test
    void metadataAddAndRead() {
        String dir = freshDir();
        put(dir + "/m.txt", "m".getBytes());
        given().queryParam("path", dir + "/m.txt").contentType(ContentType.JSON)
                .body(Map.of("attribute", "color", "value", "blue", "unit", "rgb"))
                .post("/irods/metadata").then().statusCode(204);
        given().queryParam("path", dir + "/m.txt").get("/irods/metadata").then().statusCode(200)
                .body("attribute", hasItem("color")).body("value", hasItem("blue")).body("unit", hasItem("rgb"));
    }

    @Test
    void aclGrantsReadToPublic() {
        String dir = freshDir();
        put(dir + "/acl.txt", "a".getBytes());
        given().queryParam("path", dir + "/acl.txt").queryParam("user", "public").queryParam("perm", "read")
                .post("/irods/acl").then().statusCode(204);
        // The grant is visible in the catalog.
        given().queryParam("q", "SELECT DATA_ACCESS_PERM_NAME WHERE COLL_NAME = '" + dir
                + "' AND DATA_NAME = 'acl.txt' AND DATA_ACCESS_USER_NAME = 'public'")
                .get("/irods/query").then().statusCode(200).body("rows[0][0]", containsString("read"));
    }

    @Test
    void ruleEchoesInputAndStdout() {
        given().contentType(ContentType.JSON)
                .body(Map.of("rule", "writeLine('stdout', 'hi'); *out = *in ++ '!';",
                        "inputs", Map.of("*in", "x"), "outputs", java.util.List.of("*out")))
                .post("/irods/rule").then().statusCode(200)
                .body("outputs.'*out'", equalTo("x!")).body("stdout", equalTo("hi\n"));
    }

    @Test
    void checksumOfKnownContent() {
        String dir = freshDir();
        put(dir + "/c.txt", "abc".getBytes());
        // iRODS stores sha2 checksums as "sha2:" plus base64; SHA-256("abc") starts with ungWv48B...
        given().queryParam("path", dir + "/c.txt").get("/irods/checksum").then().statusCode(200)
                .body(equalTo("sha2:ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0="));
    }

    @Test
    void createCollectionRenameCopyTouchStat() {
        String dir = freshDir();
        put(dir + "/one.txt", "1".getBytes());
        given().queryParam("from", dir + "/one.txt").queryParam("to", dir + "/two.txt")
                .post("/irods/rename").then().statusCode(204);
        given().queryParam("from", dir + "/two.txt").queryParam("to", dir + "/three.txt")
                .post("/irods/copy").then().statusCode(204);
        given().queryParam("path", dir + "/three.txt").post("/irods/touch").then().statusCode(204);
        given().queryParam("path", dir + "/three.txt").get("/irods/stat").then().statusCode(200)
                .body("size", equalTo(1)).body("owner", equalTo("rods"));
        assertThat(get(dir + "/three.txt")).isEqualTo("1".getBytes());
    }

    @Test
    void replicateToSecondResource() {
        String dir = freshDir();
        put(dir + "/r.txt", "r".getBytes());
        given().queryParam("path", dir + "/r.txt").queryParam("resc", "altResc")
                .post("/irods/replicate").then().statusCode(204);
        given().queryParam("q", "SELECT RESC_NAME WHERE COLL_NAME = '" + dir + "' AND DATA_NAME = 'r.txt'")
                .get("/irods/query").then().statusCode(200)
                .body("rows.flatten()", hasItem("altResc"));
    }
}
