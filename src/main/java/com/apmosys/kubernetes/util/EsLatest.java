package com.apmosys.kubernetes.util;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramBucket;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;

import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregate;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.TopMetrics;

/**
 * Shared helpers for "latest value of some fields" aggregations (filter + top_metrics sorted by @timestamp desc).
 * The top_metrics sub-aggregation is always named "m"; read it back with latestOf(...).
 */
public final class EsLatest {

    private static final int MAX_BUCKETS = 10000;
    private static final Pattern INTERVAL = Pattern.compile("(\\d+)([smhd])");

    private EsLatest() {
    }

    /** Latest document in which ALL given fields exist. */
    public static Aggregation latest(String... fields) {
        return Aggregation.of(a -> a
                .filter(f -> f.bool(b -> {
                    for (String field : fields) {
                        b.filter(x -> x.exists(e -> e.field(field)));
                    }
                    return b;
                }))
                .aggregations("m", m -> m.topMetrics(tm -> {
                    for (String field : fields) {
                        tm.metrics(mv -> mv.field(field));
                    }
                    return tm.size(1).sort(s -> s.field(sf -> sf.field("@timestamp").order(SortOrder.Desc)));
                })));
    }

    /** Latest document, whatever it contains: fields it lacks come back as null. */
    public static Aggregation latestAny(String... fields) {
        return Aggregation.of(a -> a
                .filter(f -> f.matchAll(m -> m))
                .aggregations("m", m -> m.topMetrics(tm -> {
                    for (String field : fields) {
                        tm.metrics(mv -> mv.field(field));
                    }
                    return tm.size(1).sort(s -> s.field(sf -> sf.field("@timestamp").order(SortOrder.Desc)));
                })));
    }

    /** field -> value of the latest document, or null when the bucket had no matching document. */
    public static Map<String, FieldValue> latestOf(Aggregate filterAggregate) {
        if (filterAggregate == null || !filterAggregate.isFilter()) {
            return null;
        }
        Aggregate m = filterAggregate.filter().aggregations().get("m");
        if (m == null || !m.isTopMetrics()) {
            return null;
        }
        List<TopMetrics> top = m.topMetrics().top();
        return top.isEmpty() ? null : top.get(0).metrics();
    }

    public static Double asDouble(FieldValue v) {
        if (v == null || v.isNull()) {
            return null;
        }
        if (v.isDouble()) {
            return v.doubleValue();
        }
        if (v.isLong()) {
            return (double) v.longValue();
        }
        if (v.isString()) {
            try {
                return Double.parseDouble(v.stringValue());
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return null;
    }

    public static String asString(FieldValue v) {
        if (v == null || v.isNull()) {
            return null;
        }
        if (v.isString()) {
            return v.stringValue();
        }
        if (v.isBoolean()) {
            return String.valueOf(v.booleanValue());
        }
        if (v.isLong()) {
            return String.valueOf(v.longValue());
        }
        if (v.isDouble()) {
            return String.valueOf(v.doubleValue());
        }
        return null;
    }

    public static double orZero(Double value) {
        return value == null ? 0.0 : value;
    }

    public static double finite(double value) {
        return Double.isNaN(value) || Double.isInfinite(value) ? 0.0 : value;
    }

    // ------------------------------------------------------------------ searches built on the helpers above

    /** entity name -> latest values of fields (requireAll: skip entities whose latest doc lacks a field). */
    public static Map<String, Map<String, FieldValue>> latestPerEntity(ElasticsearchClient client, String index,
                                                                       Query query, String entityField, boolean requireAll, String... fields) throws IOException {
        Aggregation latestAgg = requireAll ? latest(fields) : latestAny(fields);
        SearchResponse<Void> response = client.search(SearchRequest.of(s -> s.index(index).ignoreUnavailable(true)
                        .size(0).query(query)
                        .aggregations("entities", EsQueryService.terms(entityField, MAX_BUCKETS, Map.of("latest", latestAgg)))),
                Void.class);

        Map<String, Map<String, FieldValue>> result = new LinkedHashMap<>();
        if (!response.aggregations().containsKey("entities")) {
            return result;
        }
        for (StringTermsBucket bucket : response.aggregations().get("entities").sterms().buckets().array()) {
            Map<String, FieldValue> values = latestOf(bucket.aggregations().get("latest"));
            if (values != null) {
                result.put(bucket.key().stringValue(), values);
            }
        }
        return result;
    }

    /** time bucket -> sum over entities of the latest value of valueField inside that bucket. */
    public static Map<String, Double> sumLatestPerBucket(ElasticsearchClient client, String index, Query query,
                                                         String entityField, String valueField, Instant start, Instant end, String interval) throws IOException {
        return sumPerBucket(client, index, query, entityField, valueField, start, end, interval, "none");
    }

    /**
     * time bucket -> sum over entities of one value per bucket.
     * aggregation: "none" = latest value in the bucket, "avg" = average in the bucket, "max" = maximum in the bucket.
     * Use "none" for counters (restarts, network bytes).
     */
    public static Map<String, Double> sumPerBucket(ElasticsearchClient client, String index, Query query,
                                                   String entityField, String valueField, Instant start, Instant end, String interval,
                                                   String aggregation) throws IOException {
        boolean avg = "avg".equals(aggregation);
        boolean max = "max".equals(aggregation);
        Aggregation inner = avg ? Aggregation.of(a -> a.avg(v -> v.field(valueField)))
                : max ? Aggregation.of(a -> a.max(v -> v.field(valueField)))
                : latest(valueField);

        Aggregation byEntity = EsQueryService.terms(entityField, MAX_BUCKETS, Map.of("by_time",
                EsQueryService.dateHistrogram(interval, start, end, Map.of("latest", inner))));
        SearchResponse<Void> response = client.search(SearchRequest.of(s -> s.index(index).ignoreUnavailable(true)
                .size(0).query(query).aggregations("entities", byEntity)), Void.class);

        Map<String, Double> sums = new TreeMap<>();
        if (!response.aggregations().containsKey("entities")) {
            return sums;
        }
        for (StringTermsBucket entity : response.aggregations().get("entities").sterms().buckets().array()) {
            for (DateHistogramBucket bucket : entity.aggregations().get("by_time").dateHistogram().buckets().array()) {
                Aggregate value = bucket.aggregations().get("latest");
                Double number;
                if (avg || max) {
                    number = gaugeValue(value);
                } else {
                    Map<String, FieldValue> latest = latestOf(value);
                    number = latest == null ? null : asDouble(latest.get(valueField));
                }
                if (number != null) {
                    sums.merge(CommonUtils.bucketKey(bucket.key(), interval), number, Double::sum);
                }
            }
        }
        return sums;
    }

    private static Double gaugeValue(Aggregate aggregate) {
        if (aggregate == null) {
            return null;
        }
        double value;
        if (aggregate.isAvg()) {
            value = aggregate.avg().value();
        } else if (aggregate.isMax()) {
            value = aggregate.max().value();
        } else {
            return null;
        }
        return Double.isNaN(value) || Double.isInfinite(value) ? null : value;
    }

    /** Newest matching documents as nested _source maps. */
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public static List<Map<String, Object>> latestDocs(ElasticsearchClient client, String index, Query query, int size)
            throws IOException {
        SearchResponse<Map> response = client.search(SearchRequest.of(s -> s.index(index).ignoreUnavailable(true)
                .size(size).query(query)
                .sort(so -> so.field(f -> f.field("@timestamp").order(SortOrder.Desc)))), Map.class);
        List<Map<String, Object>> docs = new ArrayList<>();
        response.hits().hits().forEach(hit -> {
            if (hit.source() != null) {
                docs.add((Map<String, Object>) hit.source());
            }
        });
        return docs;
    }

    public static Map<String, Object> latestDoc(ElasticsearchClient client, String index, Query query)
            throws IOException {
        List<Map<String, Object>> docs = latestDocs(client, index, query, 1);
        return docs.isEmpty() ? Map.of() : docs.get(0);
    }

    /** key (value at keyPath) -> newest document with that key. */
    public static Map<String, Map<String, Object>> latestDocsByKey(ElasticsearchClient client, String index,
                                                                   Query query, String keyPath, int maxDocs) throws IOException {
        Map<String, Map<String, Object>> byKey = new LinkedHashMap<>();
        for (Map<String, Object> doc : latestDocs(client, index, query, maxDocs)) {
            String key = str(path(doc, keyPath));
            if (key != null) {
                byKey.putIfAbsent(key, doc);
            }
        }
        return byKey;
    }

    // ------------------------------------------------------------------ _source map helpers

    /** Walks a nested _source map with a dotted path ("kubernetes.pod.ip"); also accepts flattened keys. */
    @SuppressWarnings("unchecked")
    public static Object path(Object node, String dotted) {
        if (!(node instanceof Map<?, ?> raw)) {
            return null;
        }
        Map<String, Object> map = (Map<String, Object>) raw;
        Object direct = map.get(dotted);
        if (direct != null) {
            return direct;
        }
        int dot = dotted.indexOf('.');
        while (dot > 0) {
            Object child = map.get(dotted.substring(0, dot));
            if (child != null) {
                Object found = path(child, dotted.substring(dot + 1));
                if (found != null) {
                    return found;
                }
            }
            dot = dotted.indexOf('.', dot + 1);
        }
        return null;
    }

    public static String str(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    public static Double num(Object value) {
        if (value instanceof Number n) {
            return n.doubleValue();
        }
        if (value instanceof String s) {
            try {
                return Double.parseDouble(s);
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return null;
    }

    public static double intervalSeconds(String interval) {
        Matcher m = INTERVAL.matcher(interval == null ? "" : interval);
        if (!m.matches()) {
            return 60;
        }
        long n = Long.parseLong(m.group(1));
        return switch (m.group(2)) {
            case "s" -> n;
            case "m" -> n * 60.0;
            case "h" -> n * 3600.0;
            default -> n * 86400.0;
        };
    }
}