package org.sitenetsoft.quarkus.irods.client.internal;

import java.util.ArrayList;

import org.irods.irods4j.low_level.protocol.packing_instructions.KeyValPair_PI;

/**
 * Builds a KeyValPair_PI, the keyword list nearly every iRODS request carries. A flag keyword
 * such as forceFlag has an empty value.
 */
public final class Kvp {

    private final KeyValPair_PI pi = new KeyValPair_PI();

    public Kvp() {
        pi.keyWord = new ArrayList<>();
        pi.svalue = new ArrayList<>();
    }

    /** Adds a keyword with a value. */
    public Kvp put(String keyword, String value) {
        pi.keyWord.add(keyword);
        pi.svalue.add(value);
        pi.ssLen++;
        return this;
    }

    /** Adds a keyword without a value. */
    public Kvp flag(String keyword) {
        return put(keyword, "");
    }

    /** Adds the keyword (without a value) only when {@code on} is true. */
    public Kvp flagIf(boolean on, String keyword) {
        return on ? flag(keyword) : this;
    }

    public KeyValPair_PI build() {
        return pi;
    }
}
