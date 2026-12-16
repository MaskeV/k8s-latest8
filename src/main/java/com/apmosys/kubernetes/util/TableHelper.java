package com.apmosys.kubernetes.util;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.aggregations.*;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchResponse;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

import static com.apmosys.kubernetes.util.EsQueryService.*;

/** Common helpers used by all table APIs. */
public class TableHelper {

    /** Tables show the CURRENT state, so we only look at the last few minutes before "et". */
    private static final Duration LATEST_WINDOW = Duration.ofMinutes(5);
    private static final int MAX_BUCKETS = 1000;
    /** Elasticsearch accepts at most 10 metrics in one top_metrics aggregation. */
    private static final int TOP_METRICS_MAX = 10;


    public static Query nodeFilter(Scope scope) {
        Query byHost = scope.hosts() == null || scope.hosts().isEmpty() ? null : termsFilter("host.name", scope.hosts());
        if (scope.node() == null) {
            return byHost != null ? byHost : Query.of(q -> q.matchNone(m -> m));
        }
        Query byNode = Query.of(q -> q.term(t -> t.field("kubernetes.node.name").value(scope.node())));
        if (byHost == null) {
            return byNode;
        }
        return Query.of(q -> q.bool(b -> b.should(byNode)
                .should(x -> x.bool(y -> y.mustNot(n -> n.exists(e -> e.field("kubernetes.node.name"))).filter(byHost)))
                .minimumShouldMatch("1")));
    }

    /** node + dataset + time range + optional namespace / pod filters */
    public static Query tableQuery(Scope scope, Instant start, Instant end, String dataset,
                                   List<String> namespaces, List<String> pods) {
        Query namespaceFilter = termsFilter("kubernetes.namespace", namespaces);
        Query podFilter = termsFilter("kubernetes.pod.name", pods);
        return Query.of(q -> q.bool(b -> {
            b.filter(nodeFilter(scope))
                    .filter(datasetFilter(dataset))
                    .filter(timerangeFilter(start, end));
            if (namespaceFilter != null) b.filter(namespaceFilter);
            if (podFilter != null) b.filter(podFilter);
            return b;
        }));
    }

    /**
     * One row per unique combination of "keys", holding the latest value of every field.
     *
     * @param keys   output name -> ES field that identifies a row, e.g. namespace, pod  (use LinkedHashMap)
     * @param fields output name -> ES field whose latest value we want
     */
    public static List<Map<String, Object>> latestRows(ElasticsearchClient client, String index,
                                                       Scope scope, String st, String et, String dataset,
                                                       List<String> namespaces, List<String> pods,
                                                       LinkedHashMap<String, String> keys,
                                                       Map<String, String> fields) throws IOException {
        Instant end = CommonUtils.parseInstant(et);
        Instant start = CommonUtils.parseInstant(st);
        // current state = the last minutes before et, but never a window that lies after now
        Instant now = Instant.now();
        Instant latest = (end.isAfter(now) ? now : end).minus(LATEST_WINDOW);
        Instant from = start.isAfter(latest) ? start : latest;

        // One top_metrics per 10 fields (before: one filter + top_metrics, i.e. one sort, per field).
        // All fields of a chunk come from the same newest document of the key.
        List<String> esFields = new ArrayList<>(fields.values());
        Map<String, Aggregation> leaf = new HashMap<>();
        for (int i = 0; i < esFields.size(); i += TOP_METRICS_MAX) {
            leaf.put("m" + (i / TOP_METRICS_MAX),
                    latestDocument(esFields.subList(i, Math.min(esFields.size(), i + TOP_METRICS_MAX))));
        }

        // build the nested terms from the inside out: keys[0] > keys[1] > ... > latest values
        List<String> names = new ArrayList<>(keys.keySet());
        Map<String, Aggregation> aggs = leaf;
        for (int i = names.size() - 1; i >= 0; i--) {
            aggs = Map.of(names.get(i), terms(keys.get(names.get(i)), MAX_BUCKETS, aggs));
        }
        Map<String, Aggregation> root = aggs;

        SearchResponse<Void> response = client.search(s -> s.index(index)
                .size(0)
                .trackTotalHits(t -> t.enabled(false))     // only aggregations are read, no need to count hits
                .query(tableQuery(scope, from, end, dataset, namespaces, pods))
                .aggregations(root), Void.class);

        List<Map<String, Object>> rows = new ArrayList<>();
        collect(response.aggregations(), names, 0, new LinkedHashMap<>(), fields, rows);
        return rows;
    }

    /** Newest document of the bucket, with the given fields taken from that one document. */
    private static Aggregation latestDocument(List<String> esFields) {
        List<TopMetricsValue> metrics = esFields.stream().map(f -> TopMetricsValue.of(v -> v.field(f))).toList();
        return Aggregation.of(a -> a.topMetrics(tm -> tm.metrics(metrics).size(1)
                .sort(s -> s.field(sf -> sf.field("@timestamp").order(SortOrder.Desc)))));
    }

    private static void collect(Map<String, Aggregate> aggs, List<String> keys, int level,
                                Map<String, Object> keyValues, Map<String, String> fields,
                                List<Map<String, Object>> rows) {
        Aggregate aggregate = aggs.get(keys.get(level));
        if (aggregate == null || !aggregate.isSterms()) return;   // no matching data

        for (StringTermsBucket bucket : aggregate.sterms().buckets().array()) {
            keyValues.put(keys.get(level), bucket.key().stringValue());
            if (level < keys.size() - 1) {
                collect(bucket.aggregations(), keys, level + 1, keyValues, fields, rows);
            } else {
                Map<String, Object> row = new LinkedHashMap<>(keyValues);
                Map<String, FieldValue> latest = latestValues(bucket, fields.size());
                fields.forEach((name, esField) -> row.put(name, plain(latest.get(esField))));
                rows.add(row);
            }
        }
    }

    /** ES field -> value, merged from the top_metrics chunks of one bucket. */
    private static Map<String, FieldValue> latestValues(StringTermsBucket bucket, int fieldCount) {
        Map<String, FieldValue> merged = new HashMap<>();
        int chunks = (fieldCount + TOP_METRICS_MAX - 1) / TOP_METRICS_MAX;
        for (int i = 0; i < chunks; i++) {
            Aggregate m = bucket.aggregations().get("m" + i);
            if (m == null || !m.isTopMetrics() || m.topMetrics().top().isEmpty()) continue;
            merged.putAll(m.topMetrics().top().get(0).metrics());
        }
        return merged;
    }

    /** Like extractMetric, but without rounding (0.005 cores must not become 0.01). */
    private static Object plain(FieldValue value) {
        if (value == null || value.isNull()) return null;
        if (value.isString()) return value.stringValue();
        if (value.isBoolean()) return value.booleanValue();
        if (value.isLong()) return value.longValue();
        if (value.isDouble()) return value.doubleValue();
        return null;
    }

    /* ---------- small value helpers ---------- */

    public static LinkedHashMap<String, String> keys(String... nameAndField) {
        LinkedHashMap<String, String> map = new LinkedHashMap<>();
        for (int i = 0; i < nameAndField.length; i += 2) map.put(nameAndField[i], nameAndField[i + 1]);
        return map;
    }

    /** Join key for two rows, e.g. id(row, "namespace", "pod") */
    public static String id(Map<String, Object> row, String... names) {
        StringBuilder id = new StringBuilder();
        for (String name : names) id.append(row.get(name)).append('/');
        return id.toString();
    }

    public static Map<String, Map<String, Object>> indexBy(List<Map<String, Object>> rows, String... names) {
        Map<String, Map<String, Object>> map = new HashMap<>();
        rows.forEach(r -> map.put(id(r, names), r));
        return map;
    }

    public static Double number(Object value) {
        return value instanceof Number n ? n.doubleValue() : null;
    }


    public static boolean isUnhealthyPod(Map<String, Object> pod) {
        if ("Succeeded".equals(pod.get("status"))) return false;
        if (!"Running".equals(pod.get("status"))) return true;
        String ready = (String) pod.get("ready");   // "1/2"
        if (ready == null) return false;
        String[] parts = ready.split("/");
        return !parts[0].equals(parts[1]);
    }

    public static boolean isTrue(Object value) {
        if (value instanceof Number n) return n.intValue() != 0;
        return value != null && "true".equalsIgnoreCase(String.valueOf(value));
    }

    /** Sum of one column; null when no row has the value. */
    public static Double sum(Collection<Map<String, Object>> rows, String name) {
        Double total = null;
        for (Map<String, Object> row : rows) {
            Double v = number(row.get(name));
            if (v != null) total = (total == null ? 0 : total) + v;
        }
        return total;
    }

    public static Double round(Double value) {
        return value == null ? null : Math.round(value * 100.0) / 100.0;
    }

    public static Double percent(Double used, Double total) {
        return used == null || total == null || total == 0 ? null : round(used * 100 / total);
    }

    /** "12d 4h", "3h 20m" or "5m" */
    public static String age(Object isoTime, String et) {
        if (isoTime == null) return null;
        Duration d = Duration.between(Instant.parse(isoTime.toString()), CommonUtils.parseInstant(et));
        if (d.toDays() > 0) return d.toDays() + "d " + d.toHoursPart() + "h";
        if (d.toHours() > 0) return d.toHours() + "h " + d.toMinutesPart() + "m";
        return d.toMinutes() + "m";
    }

    public static String capitalize(Object value) {
        if (value == null || value.toString().isEmpty()) return null;
        String s = value.toString();
        return Character.toUpperCase(s.charAt(0)) + s.substring(1);
    }
}