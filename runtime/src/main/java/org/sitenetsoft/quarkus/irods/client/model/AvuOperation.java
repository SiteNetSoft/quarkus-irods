package org.sitenetsoft.quarkus.irods.client.model;

/** One step of an atomic metadata batch: add or remove one AVU. */
public record AvuOperation(Op op, Avu avu) {

    public enum Op {
        ADD("add"),
        REMOVE("remove");

        private final String wire;

        Op(String wire) {
            this.wire = wire;
        }

        /** The operation name in the atomic metadata JSON. */
        public String wire() {
            return wire;
        }
    }

    public AvuOperation {
        if (op == null || avu == null) {
            throw new IllegalArgumentException("op and avu must not be null");
        }
    }
}
