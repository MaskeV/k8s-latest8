package com.apmosys.kubernetes.util;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * Optional pagination for the table APIs. Without "page" the full list is returned, as before.
 */
public final class Pagination {

    public static final int DEFAULT_SIZE = 20;
    public static final int MAX_SIZE = 500;

    private Pagination() {
    }

    /**
     * @param sortBy columns that give the rows a fixed order, so a row cannot move between pages from one request
     *               to the next. Leave empty when the rows are already ordered (events: newest first).
     * @return the rows themselves when page is null, otherwise a {@link PageResult}
     */
    public static Object apply(List<Map<String, Object>> rows, Integer page, Integer size, String... sortBy) {
        if (page == null) return rows;
        checkPage(page);
        int limit = size == null || size < 1 ? DEFAULT_SIZE : Math.min(size, MAX_SIZE);

        List<Map<String, Object>> ordered = rows;
        if (sortBy.length > 0) {
            ordered = new ArrayList<>(rows);
            ordered.sort(comparator(sortBy));
        }
        int from = (int) Math.min((page - 1L) * limit, ordered.size());
        int to = Math.min(from + limit, ordered.size());
        return PageResult.of(ordered.subList(from, to), page, limit, ordered.size());
    }

    public static void checkPage(int page) {
        if (page < 1) throw new IllegalArgumentException("page must be 1 or higher");
    }

    private static Comparator<Map<String, Object>> comparator(String[] columns) {
        Comparator<Map<String, Object>> comparator = (a, b) -> 0;
        for (String column : columns) {
            comparator = comparator.thenComparing(row -> String.valueOf(row.get(column)));
        }
        return comparator;
    }
}