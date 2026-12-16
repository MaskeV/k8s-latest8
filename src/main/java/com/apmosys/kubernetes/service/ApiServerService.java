package com.apmosys.kubernetes.service;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.CompositeAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.CompositeAggregationSource;
import co.elastic.clients.elasticsearch._types.aggregations.CompositeBucket;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramBucket;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import com.apmosys.kubernetes.util.ChartBuckets;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.EsLatest;
import com.apmosys.kubernetes.util.ResolutionInfo;
import com.apmosys.kubernetes.util.Scope;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static com.apmosys.kubernetes.util.TableHelper.tableQuery;

/**
 * API server health of a cluster.
 *
 * Each kubernetes.apiserver document carries only some of the fields (one document per label combination),
 * so every query asks for the field it needs. Request counts, request durations and CPU seconds are cumulative
 * counters: the increase is calculated per series first and only then added up.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ApiServerService {

    private static final String DATASET = "kubernetes.apiserver";
    private static final String PREFIX = "kubernetes.apiserver.";
    private static final String ADDRESS = "service.address";
    private static final String VERB = PREFIX + "request.verb";
    private static final String CODE = PREFIX + "request.code";
    private static final String REQUESTS = PREFIX + "request.count";
    private static final String DURATION_SUM = PREFIX + "request.duration.us.sum";
    private static final String DURATION_COUNT = PREFIX + "request.duration.us.count";
    private static final String CPU = PREFIX + "process.cpu.sec";
    private static final String MEMORY = PREFIX + "process.memory.resident.bytes";
    private static final String FDS = PREFIX + "process.fds.open.count";
    private static final String INFLIGHT = PREFIX + "request.current.count";

    /** Labels that together identify one request series. */
    private static final List<String> REQUEST_LABELS = List.of(ADDRESS, VERB, CODE,
            PREFIX + "request.resource", PREFIX + "request.subresource", PREFIX + "request.scope",
            PREFIX + "request.group", PREFIX + "request.version", PREFIX + "request.dry_run",
            PREFIX + "request.component");

    private static final int PAGE = 10000;
    /** Stays below Elasticsearch's search.max_buckets (65,536 by default). */
    private static final int MAX_BUCKETS = 60000;

    /** The queries only wait for Elasticsearch, so they get their own threads. */
    private final ExecutorService queries = Executors.newFixedThreadPool(12, r -> {
        Thread t = new Thread(r, "apiserver-query");
        t.setDaemon(true);
        return t;
    });

    private final ElasticsearchClient client;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    @Value("${chart.data-delay-seconds:60}")
    private long dataDelaySeconds;

    private record Window(Instant start, Instant end, String interval, long stepMillis, ChartBuckets buckets) {
        double seconds(long bucket) {
            return buckets.coveredSeconds(Instant.ofEpochMilli(bucket));
        }
    }

    /** Increase of one series inside one time bucket; values are in the order of the requested fields. */
    private record Increase(long time, Map<String, String> labels, double[] values) {
    }

    public Map<String, Object> getHealth(Scope scope, String st, String et, String resolution, String aggregation)
            throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        ResolutionInfo info = CommonUtils.getInterval(Duration.between(start, end), resolution);
        long step = info.getStepMillis();
        // align to the bucket boundaries Elasticsearch uses (local time)
        long offset = ZoneId.of(CommonUtils.TIME_ZONE).getRules().getOffset(start).getTotalSeconds() * 1000L;
        long first = Math.floorDiv(start.toEpochMilli() + offset, step) * step - offset;
        ChartBuckets buckets = ChartBuckets.of(Instant.ofEpochMilli(first), end, step / 1000, dataDelaySeconds,
                Instant.now());
        Window w = new Window(Instant.ofEpochMilli(first), buckets.queryEnd(), info.getFixedInterval(), step, buckets);
        String gauge = gaugeMode(aggregation);

        // completed buckets, plus the running hour or day
        Map<String, Map<String, Object>> points = new LinkedHashMap<>();
        Map<String, Double> secondsOf = new HashMap<>();
        for (long t = first; t <= end.toEpochMilli() && buckets.isShown(Instant.ofEpochMilli(t)); t += step) {
            String key = CommonUtils.bucketKey(t, w.interval());
            Map<String, Object> point = new LinkedHashMap<>(); // keys are all added here
            point.put("time_bucket", key);
            point.put("partial", buckets.isPartial(Instant.ofEpochMilli(t)));
            secondsOf.put(key, w.seconds(t));
            for (String name : List.of("requests_per_sec", "throttled_429_per_sec", "server_errors_5xx_per_sec",
                    "error_pct", "latency_avg_ms", "inflight_requests", "cpu_cores", "memory_resident_bytes",
                    "open_fds")) {
                point.put(name, null);
            }
            points.put(key, point);
        }

        // run side by side: each one writes different fields of the points, which all exist already
        Map<String, Double> verbTotals = new HashMap<>();
        CompletableFuture<?>[] tasks = {
                run("requests", () -> verbTotals.putAll(requests(scope, w, points, secondsOf))),
                run("latency", () -> latency(scope, w, points)),
                run("cpu", () -> cpu(scope, w, points, secondsOf)),
                run("memory", () -> gauge(scope, w, points, "memory_resident_bytes", MEMORY, gauge)),
                run("fds", () -> gauge(scope, w, points, "open_fds", FDS, gauge)),
                run("inflight", () -> gauge(scope, w, points, "inflight_requests", INFLIGHT, gauge))
        };
        try {
            CompletableFuture.allOf(tasks).join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof UncheckedIOException io) throw io.getCause();
            throw e;
        }

        double seconds = Math.max(1, secondsOf.values().stream().mapToDouble(Double::doubleValue).sum());
        List<Map<String, Object>> byVerb = verbTotals.entrySet().stream()
                .sorted(Map.Entry.<String, Double>comparingByValue().reversed())
                .map(e -> {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("verb", e.getKey());
                    row.put("requestsPerSec", round(e.getValue() / seconds));
                    return row;
                }).toList();

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("series", new ArrayList<>(points.values()));
        result.put("requestsByVerb", byVerb);
        return result;
    }

    private interface Task {
        void run() throws IOException;
    }

    private CompletableFuture<Void> run(String name, Task task) {
        return CompletableFuture.runAsync(() -> {
            long started = System.currentTimeMillis();
            try {
                task.run();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }, queries);
    }

    /** Request and error rates; returns the number of requests per verb over the reported buckets. */
    private Map<String, Double> requests(Scope scope, Window w, Map<String, Map<String, Object>> points,
                                         Map<String, Double> secondsOf) throws IOException {
        // [total, 429, 5xx] per bucket
        Map<String, double[]> sums = new HashMap<>();
        Map<String, Double> verbs = new HashMap<>();
        for (Increase i : increases(query(scope, w, REQUESTS), w, REQUEST_LABELS, REQUESTS)) {
            String key = CommonUtils.bucketKey(i.time(), w.interval());
            if (!points.containsKey(key)) continue;
            double n = i.values()[0];
            double[] s = sums.computeIfAbsent(key, k -> new double[3]);
            String code = i.labels().get(CODE);
            s[0] += n;
            if ("429".equals(code)) s[1] += n;
            if (code != null && code.startsWith("5")) s[2] += n;
            String verb = i.labels().get(VERB);
            if (verb != null) verbs.merge(verb, n, Double::sum);
        }
        sums.forEach((key, s) -> {
            Map<String, Object> p = points.get(key);
            double seconds = secondsOf.get(key);
            p.put("requests_per_sec", round(s[0] / seconds));
            p.put("throttled_429_per_sec", round(s[1] / seconds));
            p.put("server_errors_5xx_per_sec", round(s[2] / seconds));
            p.put("error_pct", s[0] > 0 ? round((s[1] + s[2]) * 100 / s[0]) : null);
        });
        return verbs;
    }

    /** Average duration of requests. WATCH and CONNECT stay open on purpose, so they are left out. */
    private void latency(Scope scope, Window w, Map<String, Map<String, Object>> points) throws IOException {
        Query base = query(scope, w, DURATION_SUM);
        Query q = Query.of(x -> x.bool(b -> b.filter(base)
                .mustNot(n -> n.terms(t -> t.field(VERB)
                        .terms(v -> v.value(List.of(FieldValue.of("WATCH"), FieldValue.of("CONNECT"))))))));
        List<String> labels = REQUEST_LABELS.stream().filter(l -> !CODE.equals(l)).toList();

        Map<String, double[]> sums = new HashMap<>();
        for (Increase i : increases(q, w, labels, DURATION_SUM, DURATION_COUNT)) {
            double[] s = sums.computeIfAbsent(CommonUtils.bucketKey(i.time(), w.interval()), k -> new double[2]);
            s[0] += i.values()[0];
            s[1] += i.values()[1];
        }
        sums.forEach((key, s) -> {
            if (points.containsKey(key) && s[1] > 0) {
                points.get(key).put("latency_avg_ms", round(s[0] / s[1] / 1000));
            }
        });
    }

    private void cpu(Scope scope, Window w, Map<String, Map<String, Object>> points,
                     Map<String, Double> secondsOf) throws IOException {
        Map<String, Double> seconds = new HashMap<>();
        for (Increase i : increases(query(scope, w, CPU), w, List.of(ADDRESS), CPU)) {
            seconds.merge(CommonUtils.bucketKey(i.time(), w.interval()), i.values()[0], Double::sum);
        }
        seconds.forEach((key, used) -> {
            if (points.containsKey(key)) {
                points.get(key).put("cpu_cores", round(used / secondsOf.get(key)));
            }
        });
    }

    private void gauge(Scope scope, Window w, Map<String, Map<String, Object>> points, String name, String field,
                       String mode) throws IOException {
        Query q = only(tableQuery(scope, w.start(), w.end(), DATASET, null, null), field);
        EsLatest.sumPerBucket(client, index, q, ADDRESS, field, w.start(), w.end(), w.interval(), mode)
                .forEach((key, value) -> {
                    if (points.containsKey(key)) points.get(key).put(name, round(value));
                });
    }

    /** Counter query: starts before the window, so the first bucket has a previous value to compare with. */
    private Query query(Scope scope, Window w, String field) {
        Instant from = w.start().minusMillis(Math.max(w.stepMillis(), 180_000));
        return only(tableQuery(scope, from, w.end(), DATASET, null, null), field);
    }

    private static Query only(Query query, String field) {
        return Query.of(x -> x.bool(b -> b.filter(query).filter(f -> f.exists(e -> e.field(field)))));
    }

    /**
     * Increase of cumulative counters per series and time bucket. A composite aggregation pages through every
     * series; missing_bucket keeps the documents that do not have all the labels.
     */
    private List<Increase> increases(Query query, Window w, List<String> labels, String... fields) throws IOException {
        List<Map<String, CompositeAggregationSource>> sources = new ArrayList<>();
        for (String label : labels) {
            sources.add(Map.of(label, CompositeAggregationSource.of(s -> s
                    .terms(t -> t.field(label).missingBucket(true)))));
        }
        Map<String, Aggregation> subs = new LinkedHashMap<>();
        for (int i = 0; i < fields.length; i++) {
            String field = fields[i];
            subs.put("max" + i, Aggregation.of(a -> a.max(m -> m.field(field))));
            subs.put("min" + i, Aggregation.of(a -> a.min(m -> m.field(field))));
        }

        // one page entry per series, with its time buckets inside: far fewer pages than one entry per series and minute
        Aggregation time = Aggregation.of(a -> a.dateHistogram(d -> d.field("@timestamp")
                        .fixedInterval(i -> i.time(w.interval())).timeZone(CommonUtils.TIME_ZONE).minDocCount(1))
                .aggregations(subs));
        long lookback = Math.max(w.stepMillis(), 180_000);
        long buckets = (w.end().toEpochMilli() - w.start().toEpochMilli() + lookback) / w.stepMillis() + 2;
        int page = (int) Math.max(1, Math.min(PAGE, MAX_BUCKETS / (buckets + 1)));

        List<Increase> result = new ArrayList<>();
        Map<String, FieldValue> after = null;
        int pages = 0;
        int count = 0;
        while (true) {
            Map<String, FieldValue> from = after;
            Aggregation series = Aggregation.of(a -> a.composite(c -> {
                c.size(page).sources(sources);
                if (from != null) c.after(from);
                return c;
            }).aggregations("time", time));
            SearchResponse<Void> response = client.search(s -> s.index(index).ignoreUnavailable(true).size(0)
                    .trackTotalHits(t -> t.enabled(false))
                    .query(query)
                    .aggregations("series", series), Void.class);
            if (!response.aggregations().containsKey("series")) break;
            CompositeAggregate composite = response.aggregations().get("series").composite();
            pages++;

            for (CompositeBucket entry : composite.buckets().array()) {
                count++;
                Map<String, String> key = new HashMap<>();
                for (String label : labels) {
                    key.put(label, EsLatest.asString(entry.key().get(label)));
                }
                // time buckets arrive in order, so "last" is the bucket before this one
                double[] last = null;
                for (DateHistogramBucket bucket : entry.aggregations().get("time").dateHistogram().buckets().array()) {
                    double[] high = new double[fields.length];
                    double[] increase = new double[fields.length];
                    for (int i = 0; i < fields.length; i++) {
                        high[i] = bucket.aggregations().get("max" + i).max().value();
                        double low = bucket.aggregations().get("min" + i).min().value();
                        if (last == null) {
                            increase[i] = high[i] - low;
                        } else {
                            // a smaller value means the API server restarted and counts from zero again
                            increase[i] = high[i] >= last[i] ? high[i] - last[i] : high[i];
                        }
                        if (!Double.isFinite(increase[i])) increase[i] = 0;
                    }
                    last = high;
                    result.add(new Increase(bucket.key(), key, increase));
                }
            }
            if (composite.buckets().array().size() < page || composite.afterKey().isEmpty()) break;
            after = composite.afterKey();
        }
        return result;
    }

    private static String gaugeMode(String aggregation) {
        String a = aggregation == null ? "" : aggregation.trim().toLowerCase();
        return a.startsWith("av") ? "avg" : a.startsWith("max") ? "max" : "none";
    }

    private static double round(double value) {
        return Math.round(value * 100.0) / 100.0;
    }
}