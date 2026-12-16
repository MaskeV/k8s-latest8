package com.apmosys.kubernetes.util;

import java.util.List;


public record   Scope(List<String> hosts, String node) {

    /** Only the node name (used for per-node lookups inside a cluster request). */
    public static Scope ofNode(String node) {
        return new Scope(null, node);
    }
}