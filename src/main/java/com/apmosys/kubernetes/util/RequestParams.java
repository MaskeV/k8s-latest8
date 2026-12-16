package com.apmosys.kubernetes.util;

import java.util.List;

/** Controllers take single values (one namespace, one pod); the services still filter with lists. */
public final class RequestParams {

    private RequestParams() {
    }

    /** null for a missing or blank value (no filter), otherwise a one-element list. */
    public static List<String> one(String value) {
        return value == null || value.isBlank() ? null : List.of(value);
    }
}