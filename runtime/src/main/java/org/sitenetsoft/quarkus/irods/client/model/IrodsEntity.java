package org.sitenetsoft.quarkus.irods.client.model;

/**
 * The catalog object that metadata is attached to. Each kind knows the flag of the modAVU
 * request (the same flags the imeta command takes) and the entity_type of the atomic JSON.
 */
public sealed interface IrodsEntity {

    /** The flag in {@code arg1} of ModAVUMetadataInp_PI: -d, -C, -R or -u. */
    String modAvuFlag();

    /** The {@code entity_type} of the atomic metadata JSON. */
    String atomicType();

    /** The path or name that identifies the entity. */
    String name();

    record DataObject(String path) implements IrodsEntity {
        public DataObject {
            requireText(path, "path");
        }

        public String modAvuFlag() {
            return "-d";
        }

        public String atomicType() {
            return "data_object";
        }

        public String name() {
            return path;
        }
    }

    record Collection(String path) implements IrodsEntity {
        public Collection {
            requireText(path, "path");
        }

        public String modAvuFlag() {
            return "-C";
        }

        public String atomicType() {
            return "collection";
        }

        public String name() {
            return path;
        }
    }

    record Resource(String name) implements IrodsEntity {
        public Resource {
            requireText(name, "name");
        }

        public String modAvuFlag() {
            return "-R";
        }

        public String atomicType() {
            return "resource";
        }
    }

    record User(String name) implements IrodsEntity {
        public User {
            requireText(name, "name");
        }

        public String modAvuFlag() {
            return "-u";
        }

        public String atomicType() {
            return "user";
        }
    }

    private static void requireText(String s, String what) {
        if (s == null || s.isBlank()) {
            throw new IllegalArgumentException("entity " + what + " must not be null or blank");
        }
    }
}
