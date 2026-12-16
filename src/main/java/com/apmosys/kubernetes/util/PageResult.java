package com.apmosys.kubernetes.util;

import java.util.List;

/** One page of a table. page starts at 1. */
public record PageResult<T>(List<T> rows, int page, int size, long totalRows, long totalPages) {

    public static <T> PageResult<T> of(List<T> rows, int page, int size, long totalRows) {
        return new PageResult<>(rows, page, size, totalRows, (totalRows + size - 1) / size);
    }
}