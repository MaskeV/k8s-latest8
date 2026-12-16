package com.apmosys.kubernetes.service;

import com.apmosys.kubernetes.util.ChartBuckets;
import com.apmosys.kubernetes.util.Scope;
import com.apmosys.kubernetes.util.SnapshotCache;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramBucket;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchResponse;

import com.apmosys.kubernetes.service.table.ContainerTableService;
import com.apmosys.kubernetes.service.table.NodeTableService;
import com.apmosys.kubernetes.service.table.PodTableService;
import com.apmosys.kubernetes.service.table.WorkloadTableService;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.EsLatest;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static com.apmosys.kubernetes.util.EsQueryService.cardinality;
import static com.apmosys.kubernetes.util.EsQueryService.dateHistrogram;
import static com.apmosys.kubernetes.util.EsQueryService.max;
import static com.apmosys.kubernetes.util.EsQueryService.min;
import static com.apmosys.kubernetes.util.EsQueryService.terms;
import static com.apmosys.kubernetes.util.TableHelper.*;


@Service
@RequiredArgsConstructor
public class UsageChartService {

    private static final int TOP = 5;
    /** Runs the independent ES queries of a chart side by side. Only leaf queries go here, never a task that submits more. */
    private static final ExecutorService QUERY_POOL = Executors.newFixedThreadPool(24);
    private static final String NODE = "kubernetes.node.name";
    private static final String POD = "kubernetes.pod.name";
    private static final String RESTARTS = "kubernetes.container.status.restarts";

    private final ElasticsearchClient client;
    private final NodeTableService nodeTableService;
    private final PodTableService podTableService;
    private final ContainerTableService containerTableService;
    private final WorkloadTableService workloadTableService;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    /** How far behind "now" the charts read, so samples still on the way do not show as dips. */
    @Value("${chart.data-delay-seconds:60}")
    private long dataDelaySeconds;

    /** "end" is the upper limit of the queries, which can be earlier than the requested end. */
    private record Window(Instant start, Instant end, String interval, double seconds, String aggregation,
                          ChartBuckets buckets) {
    }

    private record Allocation(Double cpuCores, Double memoryBytes, Double pods) {
    }

    private record Requests(Double cpuCores, Double cpuLimitCores, Double memoryBytes, Double memoryLimitBytes) {
    }

    /* ================= cluster overview ================= */

    /** CPU %, memory %, pod restarts per bucket, plus the top pods by CPU and memory. */
    public Map<String, Object> getClusterUsage(Scope scope, String st, String et, String resolution, String aggregation)
            throws IOException {
        Window w = window(st, et, resolution, aggregation);
        CompletableFuture<Allocation> allocationTask = async(() -> allocation(scope, st, et));
        var podsTask = async(() -> podTableService.getPods(scope, st, et, null, null));

        Map<String, Map<String, Object>> points = new TreeMap<>();
        Batch batch = new Batch();
        addNodeUsage(batch, scope, w);
        Query containers = tableQuery(scope, w.start(), w.end(), "kubernetes.state_container", null, null);
        batch.add("pod_restarts", () -> restartIncreases(containers, w));
        List<Map<String, Object>> pods = await(podsTask);
        Allocation allocation = await(allocationTask);
        batch.into(points);
        percentOf(points, "cpu_usage_nanocores", "cpu_pct_of_allocatable", allocation.cpuCores() == null ? null : allocation.cpuCores() * 1e9);
        percentOf(points, "memory_working_set_bytes", "memory_pct_of_allocatable", allocation.memoryBytes());

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("series", finish(points, w, List.of("cpu_usage_nanocores", "cpu_pct_of_allocatable",
                "memory_working_set_bytes", "memory_pct_of_allocatable", "pod_restarts")));
        result.put("topCpuPods", top(pods, "cpuMillicores", "cpuCores", 1000));
        result.put("topMemoryPods", top(pods, "memoryBytes", "memoryBytes", 1));
        return result;
    }

    /* ================= nodes page (resource analysis) ================= */

    /** Usage, requests and limits as % of allocatable, plus pods against pod capacity. */
    public Map<String, Object> getNodesUsage(Scope scope, String st, String et, String resolution, String aggregation)
            throws IOException {
        Window w = window(st, et, resolution, aggregation);
        CompletableFuture<Allocation> allocationTask = async(() -> allocation(scope, st, et));

        Map<String, Map<String, Object>> points = new TreeMap<>();
        Batch batch = new Batch();
        addNodeUsage(batch, scope, w);
        Query containers = tableQuery(scope, w.start(), w.end(), "kubernetes.state_container", null, null);
        batch.add("cpu_requests_cores", () -> sums(containers, "container.id", "kubernetes.container.cpu.request.cores", w));
        batch.add("cpu_limits_cores", () -> sums(containers, "container.id", "kubernetes.container.cpu.limit.cores", w));
        batch.add("memory_requests_bytes", () -> sums(containers, "container.id", "kubernetes.container.memory.request.bytes", w));
        batch.add("memory_limits_bytes", () -> sums(containers, "container.id", "kubernetes.container.memory.limit.bytes", w));
        batch.add("pods", () -> podsPerBucket(tableQuery(scope, w.start(), w.end(), "kubernetes.pod", null, null), w));

        Allocation allocation = await(allocationTask);
        batch.into(points);
        Double cpuNano = allocation.cpuCores() == null ? null : allocation.cpuCores() * 1e9;
        percentOf(points, "cpu_usage_nanocores", "cpu_usage_pct", cpuNano);
        percentOf(points, "cpu_requests_cores", "cpu_requests_pct", allocation.cpuCores());
        percentOf(points, "cpu_limits_cores", "cpu_limits_pct", allocation.cpuCores());
        percentOf(points, "memory_working_set_bytes", "memory_usage_pct", allocation.memoryBytes());
        percentOf(points, "memory_requests_bytes", "memory_requests_pct", allocation.memoryBytes());
        percentOf(points, "memory_limits_bytes", "memory_limits_pct", allocation.memoryBytes());

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("series", finish(points, w, List.of("cpu_usage_pct", "cpu_requests_pct", "cpu_limits_pct",
                "memory_usage_pct", "memory_requests_pct", "memory_limits_pct", "pods")));
        result.put("podCapacity", allocation.pods());
        return result;
    }

    /* ================= node details ================= */

    public Map<String, Object> getNodeUsage(Scope scope, String st, String et, String resolution, String aggregation)
            throws IOException {
        Window w = window(st, et, resolution, aggregation);
        CompletableFuture<Allocation> allocationTask = async(() -> allocation(scope, st, et));

        Map<String, Map<String, Object>> points = new TreeMap<>();
        Batch batch = new Batch();
        addNodeUsage(batch, scope, w);
        Query nodeQuery = tableQuery(scope, w.start(), w.end(), "kubernetes.node", null, null);
        batch.add("filesystem_used_bytes", () -> sums(nodeQuery, NODE, "kubernetes.node.fs.used.bytes", w));
        batch.add("filesystem_capacity_bytes", () -> sums(nodeQuery, NODE, "kubernetes.node.fs.capacity.bytes", w));
        batch.add("network_rx_bytes_per_sec", () -> rates(sums(nodeQuery, NODE, "kubernetes.node.network.rx.bytes", w), w));
        batch.add("network_tx_bytes_per_sec", () -> rates(sums(nodeQuery, NODE, "kubernetes.node.network.tx.bytes", w), w));
        batch.add("pods", () -> podsPerBucket(tableQuery(scope, w.start(), w.end(), "kubernetes.pod", null, null), w));

        // requests and limits of the containers on this node (sum of containers), for the request / limit lines
        Query containers = tableQuery(scope, w.start(), w.end(), "kubernetes.state_container", null, null);
        batch.add("cpu_requests_cores", () -> sums(containers, "container.id", "kubernetes.container.cpu.request.cores", w));
        batch.add("cpu_limits_cores", () -> sums(containers, "container.id", "kubernetes.container.cpu.limit.cores", w));
        batch.add("memory_requests_bytes", () -> sums(containers, "container.id", "kubernetes.container.memory.request.bytes", w));
        batch.add("memory_limits_bytes", () -> sums(containers, "container.id", "kubernetes.container.memory.limit.bytes", w));

        Allocation allocation = await(allocationTask);
        batch.into(points);
        percentOf(points, "cpu_usage_nanocores", "cpu_pct_of_allocatable", allocation.cpuCores() == null ? null : allocation.cpuCores() * 1e9);
        percentOf(points, "memory_working_set_bytes", "memory_pct_of_allocatable", allocation.memoryBytes());
        percentOf(points, "cpu_requests_cores", "cpu_requests_pct", allocation.cpuCores());
        percentOf(points, "cpu_limits_cores", "cpu_limits_pct", allocation.cpuCores());
        percentOf(points, "memory_requests_bytes", "memory_requests_pct", allocation.memoryBytes());
        percentOf(points, "memory_limits_bytes", "memory_limits_pct", allocation.memoryBytes());
        for (Map<String, Object> p : points.values()) {
            p.put("filesystem_used_pct", percent(number(p.get("filesystem_used_bytes")), number(p.get("filesystem_capacity_bytes"))));
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("series", finish(points, w, List.of("cpu_usage_nanocores", "cpu_pct_of_allocatable",
                "memory_working_set_bytes", "memory_pct_of_allocatable", "cpu_requests_pct", "cpu_limits_pct",
                "memory_requests_pct", "memory_limits_pct", "cpu_requests_cores", "cpu_limits_cores",
                "memory_requests_bytes", "memory_limits_bytes", "filesystem_used_bytes",
                "filesystem_capacity_bytes", "filesystem_used_pct", "network_rx_bytes_per_sec",
                "network_tx_bytes_per_sec", "pods")));
        result.put("podCapacity", allocation.pods());
        return result;
    }

    /* ================= namespace details ================= */

    public Map<String, Object> getNamespaceUsage(Scope scope, String st, String et, String resolution, String aggregation,
                                                 String namespace) throws IOException {
        Window w = window(st, et, resolution, aggregation);
        CompletableFuture<Allocation> allocationTask = async(() -> allocation(scope, st, et));
        var containersTask = async(() -> containerTableService.getContainers(scope, st, et, List.of(namespace), null));

        Query q = tableQuery(scope, w.start(), w.end(), "kubernetes.pod", List.of(namespace), null);
        Map<String, Map<String, Object>> points = new TreeMap<>();
        Batch batch = new Batch();
        batch.add("cpu_usage_nanocores", () -> gauges(q, POD, "kubernetes.pod.cpu.usage.nanocores", w));
        batch.add("memory_working_set_bytes", () -> gauges(q, POD, "kubernetes.pod.memory.working_set.bytes", w));
        batch.add("network_rx_bytes_per_sec", () -> rates(sums(q, POD, "kubernetes.pod.network.rx.bytes", w), w));
        batch.add("network_tx_bytes_per_sec", () -> rates(sums(q, POD, "kubernetes.pod.network.tx.bytes", w), w));
        batch.add("pods", () -> podsPerBucket(q, w));
        Allocation allocation = await(allocationTask);
        batch.into(points);
        List<Map<String, Object>> live = liveContainers(await(containersTask));
        Requests requests = requests(live);
        percentOf(points, "cpu_usage_nanocores", "cpu_pct_of_allocatable", allocation.cpuCores() == null ? null : allocation.cpuCores() * 1e9);
        percentOf(points, "memory_working_set_bytes", "memory_pct_of_allocatable", allocation.memoryBytes());

        // request / limit per bucket, so old points are not divided by today's values
        Query containers = tableQuery(scope, w.start(), w.end(), "kubernetes.state_container", List.of(namespace), null);
        Query running = Query.of(x -> x.bool(c -> c.filter(containers)
                .mustNot(n -> n.term(t -> t.field("kubernetes.container.type").value("init")))
                .mustNot(n -> n.term(t -> t.field("kubernetes.container.status.phase").value("terminated")))));
        var totalTask = async(() -> distinctPerBucket(running, "container.id", w));

        batch.add("cpu_request_cores", () -> sums(running, "container.id", "kubernetes.container.cpu.request.cores", w));
        batch.add("memory_request_bytes", () -> sums(running, "container.id", "kubernetes.container.memory.request.bytes", w));
        Map<String, Long> total = await(totalTask); // needed by the two "limit" queries
        batch.add("cpu_limit_cores", () -> completeSums(running, "kubernetes.container.cpu.limit.cores", total, w));
        batch.add("memory_limit_bytes", () -> completeSums(running, "kubernetes.container.memory.limit.bytes", total, w));

        for (Map<String, Object> p : points.values()) {
            Double nanocores = number(p.get("cpu_usage_nanocores"));
            Double cores = nanocores == null ? null : nanocores / 1e9;
            Double memory = number(p.get("memory_working_set_bytes"));
            p.put("cpu_pct_of_request", percent(cores, number(p.get("cpu_request_cores"))));
            p.put("cpu_pct_of_limit", percent(cores, number(p.get("cpu_limit_cores"))));
            p.put("memory_pct_of_request", percent(memory, number(p.get("memory_request_bytes"))));
            p.put("memory_pct_of_limit", percent(memory, number(p.get("memory_limit_bytes"))));
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("series", finish(points, w, List.of("cpu_usage_nanocores", "cpu_pct_of_allocatable",
                "cpu_pct_of_request", "cpu_pct_of_limit", "memory_working_set_bytes", "memory_pct_of_allocatable",
                "memory_pct_of_request", "memory_pct_of_limit", "network_rx_bytes_per_sec",
                "network_tx_bytes_per_sec", "pods",
                "cpu_request_cores", "cpu_limit_cores", "memory_request_bytes", "memory_limit_bytes")));
        result.put("cpuDefaultBasis", positive(requests.cpuCores()) ? "request" : positive(requests.cpuLimitCores()) ? "limit" : null);
        result.put("memoryDefaultBasis", positive(requests.memoryLimitBytes()) ? "limit" : positive(requests.memoryBytes()) ? "request" : null);
        result.put("cpuRequestCoverage", coverage(live, "cpuRequestCores"));
        result.put("cpuLimitCoverage", coverage(live, "cpuLimitCores"));
        result.put("memoryRequestCoverage", coverage(live, "memoryRequestBytes"));
        result.put("memoryLimitCoverage", coverage(live, "memoryLimitBytes"));
        result.put("cpuRequestCores", requests.cpuCores());
        result.put("cpuLimitCores", requests.cpuLimitCores());
        result.put("memoryRequestBytes", requests.memoryBytes());
        result.put("memoryLimitBytes", requests.memoryLimitBytes());
        return result;
    }

    /* ================= workload details ================= */

    public Map<String, Object> getWorkloadUsage(Scope scope, String st, String et, String resolution, String aggregation,
                                                String namespace, String name, String type) throws IOException {
        List<String> podNames = workloadTableService.getWorkloadPods(scope, st, et, namespace, name, type).stream()
                .map(p -> String.valueOf(p.get("name"))).toList();
        return podCharts(scope, st, et, resolution, aggregation, namespace, podNames);
    }

    /* ================= pod details ================= */

    public Map<String, Object> getPodUsage(Scope scope, String st, String et, String resolution, String aggregation,
                                           String namespace, String pod) throws IOException {
        return podCharts(scope, st, et, resolution, aggregation, namespace, List.of(pod));
    }

    /** Usage summed over the given pods, as % of the requests of their containers. */
    private Map<String, Object> podCharts(Scope scope, String st, String et, String resolution, String aggregation, String namespace,
                                          List<String> pods) throws IOException {
        Map<String, Object> result = new LinkedHashMap<>();
        if (pods.isEmpty()) {       // an empty pod list would select the whole namespace
            result.put("series", List.of());
            return result;
        }
        Window w = window(st, et, resolution, aggregation);
        var containersTask = async(() -> containerTableService.getContainers(scope, st, et, List.of(namespace), pods));

        Query q = tableQuery(scope, w.start(), w.end(), "kubernetes.pod", List.of(namespace), pods);
        Map<String, Map<String, Object>> points = new TreeMap<>();
        Batch batch = new Batch();
        batch.add("cpu_usage_nanocores", () -> gauges(q, POD, "kubernetes.pod.cpu.usage.nanocores", w));
        batch.add("memory_working_set_bytes", () -> gauges(q, POD, "kubernetes.pod.memory.working_set.bytes", w));
        batch.add("network_rx_bytes_per_sec", () -> rates(sums(q, POD, "kubernetes.pod.network.rx.bytes", w), w));
        batch.add("network_tx_bytes_per_sec", () -> rates(sums(q, POD, "kubernetes.pod.network.tx.bytes", w), w));
        batch.add("pods", () -> podsPerBucket(q, w));
        batch.into(points);
        List<Map<String, Object>> live = liveContainers(await(containersTask));
        Requests requests = requests(live);
        percentOf(points, "cpu_usage_nanocores", "cpu_pct_of_request", requests.cpuCores() == null ? null : requests.cpuCores() * 1e9);
        percentOf(points, "memory_working_set_bytes", "memory_pct_of_request", requests.memoryBytes());
        // % of limit too, so the page can pick: memory against the limit shows the distance to an OOM kill,
        // CPU against the request shows right-sizing. Both stay null when the denominator is not defined.
        percentOf(points, "cpu_usage_nanocores", "cpu_pct_of_limit", requests.cpuLimitCores() == null ? null : requests.cpuLimitCores() * 1e9);
        percentOf(points, "memory_working_set_bytes", "memory_pct_of_limit", requests.memoryLimitBytes());

        result.put("series", finish(points, w, List.of("cpu_usage_nanocores", "cpu_pct_of_request", "cpu_pct_of_limit",
                "memory_working_set_bytes", "memory_pct_of_request", "memory_pct_of_limit", "network_rx_bytes_per_sec",
                "network_tx_bytes_per_sec", "pods")));
        result.put("cpuDefaultBasis", positive(requests.cpuCores()) ? "request" : positive(requests.cpuLimitCores()) ? "limit" : null);
        result.put("memoryDefaultBasis", positive(requests.memoryLimitBytes()) ? "limit" : positive(requests.memoryBytes()) ? "request" : null);
        result.put("cpuRequestCoverage", coverage(live, "cpuRequestCores"));
        result.put("cpuLimitCoverage", coverage(live, "cpuLimitCores"));
        result.put("memoryRequestCoverage", coverage(live, "memoryRequestBytes"));
        result.put("memoryLimitCoverage", coverage(live, "memoryLimitBytes"));
        result.put("cpuRequestCores", requests.cpuCores());
        result.put("cpuLimitCores", requests.cpuLimitCores());
        result.put("memoryRequestBytes", requests.memoryBytes());
        result.put("memoryLimitBytes", requests.memoryLimitBytes());
        // reference lines of the charts: request = 100 %, limit = limit / request
        result.put("cpuLimitLinePct", percent(requests.cpuLimitCores(), requests.cpuCores()));
        result.put("memoryLimitLinePct", percent(requests.memoryLimitBytes(), requests.memoryBytes()));
        return result;
    }

    /* ================= helpers ================= */

    private Window window(String st, String et, String resolution, String aggregation) {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        String interval = CommonUtils.getInterval(Duration.between(start, end), resolution).getFixedInterval();
        double seconds = EsLatest.intervalSeconds(interval);
        ChartBuckets buckets = ChartBuckets.of(start, end, (long) seconds, dataDelaySeconds, Instant.now());
        return new Window(start, buckets.queryEnd(), interval, seconds, normalize(aggregation), buckets);
    }

    /** none (default) = latest value in the bucket, avg = average, max = maximum. */
    private static String normalize(String aggregation) {
        if (aggregation == null) return "none";
        String a = aggregation.trim().toLowerCase();
        if (a.startsWith("avg") || a.startsWith("average")) return "avg";
        if (a.startsWith("max")) return "max";
        return "none";
    }

    private Allocation allocation(Scope scope, String st, String et) throws IOException {
        List<Map<String, Object>> states = nodeTableService.nodeStates(scope, st, et);
        return new Allocation(sum(states, "cpuAllocatable"), sum(states, "memoryAllocatable"), sum(states, "podsAllocatable"));
    }

    /** Requests of the containers (init containers left out); a limit only counts when every container has one. */
    private Requests requests(List<Map<String, Object>> containers) {
        List<Map<String, Object>> own = containers.stream().filter(c -> !"init".equals(c.get("type"))).toList();
        return new Requests(sum(own, "cpuRequestCores"), sumIfAll(own, "cpuLimitCores"),
                sum(own, "memoryRequestBytes"), sumIfAll(own, "memoryLimitBytes"));
    }

    private Double sumIfAll(List<Map<String, Object>> rows, String name) {
        if (rows.isEmpty()) return null;
        for (Map<String, Object> row : rows) {
            if (number(row.get(name)) == null) return null;
        }
        return sum(rows, name);
    }

    private Map<String, Double> sums(Query query, String entity, String field, Window w) throws IOException {
        return EsLatest.sumLatestPerBucket(client, index, query, entity, field, w.start(), w.end(), w.interval());
    }

    /** Sum only for the buckets in which every container defines the field. */
    private Map<String, Double> completeSums(Query query, String field, Map<String, Long> total, Window w) throws IOException {
        Query has = Query.of(x -> x.bool(c -> c.filter(query).filter(f -> f.exists(e -> e.field(field)))));
        Map<String, Long> defined = distinctPerBucket(has, "container.id", w);
        Map<String, Double> result = sums(query, "container.id", field, w);
        result.keySet().removeIf(k -> !java.util.Objects.equals(defined.get(k), total.get(k)));
        return result;
    }

    /**
     * New restarts per time bucket. Each container (namespace + pod + name) is compared only with itself and the
     * increases are added up, so a deleted pod or a new container.id cannot hide or distort another one's restarts.
     */
    private Map<String, Double> restartIncreases(Query query, Window w) throws IOException {
        Aggregation byTime = dateHistrogram(w.interval(), w.start(), w.end(),
                Map.of("low", min(RESTARTS), "high", max(RESTARTS)));
        Aggregation byContainer = terms("kubernetes.container.name", 100, Map.of("by_time", byTime));
        Aggregation byPod = terms(POD, 1000, Map.of("containers", byContainer));
        SearchResponse<Void> response = client.search(s -> s.index(index).ignoreUnavailable(true).size(0)
                .query(query)
                .aggregations("namespaces", terms("kubernetes.namespace", 1000, Map.of("pods", byPod))), Void.class);

        Map<String, Double> result = new TreeMap<>();
        if (!response.aggregations().containsKey("namespaces")) return result;
        for (var namespace : response.aggregations().get("namespaces").sterms().buckets().array()) {
            for (var pod : namespace.aggregations().get("pods").sterms().buckets().array()) {
                for (var container : pod.aggregations().get("containers").sterms().buckets().array()) {
                    Double previous = null;
                    for (DateHistogramBucket b : container.aggregations().get("by_time").dateHistogram().buckets().array()) {
                        if (b.docCount() == 0) continue;
                        double high = b.aggregations().get("high").max().value();
                        if (Double.isNaN(high) || Double.isInfinite(high)) continue;
                        // first bucket of a container: count what happened inside the bucket
                        double from = previous != null ? previous : b.aggregations().get("low").min().value();
                        result.merge(CommonUtils.bucketKey(b.key(), w.interval()), Math.max(0.0, high - from), Double::sum);
                        previous = high;
                    }
                }
            }
        }
        return result;
    }

    /** Gauges (CPU, memory) honour the aggregation of the page; counters always use the latest value. */
    private Map<String, Double> gauges(Query query, String entity, String field, Window w) throws IOException {
        return EsLatest.sumPerBucket(client, index, query, entity, field, w.start(), w.end(), w.interval(), w.aggregation());
    }

    private void addNodeUsage(Batch batch, Scope scope, Window w) {
        Query q = tableQuery(scope, w.start(), w.end(), "kubernetes.node", null, null);
        batch.add("cpu_usage_nanocores", () -> gauges(q, NODE, "kubernetes.node.cpu.usage.nanocores", w));
        batch.add("memory_working_set_bytes", () -> gauges(q, NODE, "kubernetes.node.memory.workingset.bytes", w));
    }

    private static <T> CompletableFuture<T> async(SnapshotCache.Loader<T> loader) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return loader.load();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }, QUERY_POOL);
    }

    private static <T> T await(CompletableFuture<T> task) throws IOException {
        try {
            return task.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof UncheckedIOException io) throw io.getCause();
            if (e.getCause() instanceof RuntimeException re) throw re;
            throw e;
        }
    }

    /** Queries started together; their values are merged on the request thread. */
    private class Batch {
        private final Map<String, CompletableFuture<Map<String, ? extends Number>>> tasks = new LinkedHashMap<>();

        void add(String name, SnapshotCache.Loader<Map<String, ? extends Number>> query) {
            tasks.put(name, async(query));
        }

        void into(Map<String, Map<String, Object>> points) throws IOException {
            for (var task : tasks.entrySet()) {
                UsageChartService.this.add(points, task.getKey(), await(task.getValue()));
            }
        }
    }

    /** Adds one named value to the point of every bucket in "values". */
    private void add(Map<String, Map<String, Object>> points, String name, Map<String, ? extends Number> values) {
        values.forEach((bucket, value) -> {
            Map<String, Object> point = points.computeIfAbsent(bucket, b -> {
                Map<String, Object> p = new HashMap<>();
                p.put("time_bucket", b);
                return p;
            });
            point.put(name, value);
        });
    }

    /** point[target] = point[source] / total * 100, for every point that has the source value. */
    private void percentOf(Map<String, Map<String, Object>> points, String source, String target, Double total) {
        for (Map<String, Object> p : points.values()) {
            p.put(target, percent(number(p.get(source)), total));
        }
    }

    /** Cumulative counter -> bytes per second (null for the first bucket or after a counter reset). */
    private Map<String, Double> rates(Map<String, Double> cumulative, Window w) {
        Map<String, Double> result = new TreeMap<>();
        Double previous = null;
        for (Map.Entry<String, Double> e : new TreeMap<>(cumulative).entrySet()) {
            Double current = e.getValue();
            double seconds = w.buckets().coveredSeconds(bucketStart(e.getKey()));   // shorter for a running bucket
            if (previous != null && current != null && current >= previous) {
                result.put(e.getKey(), round((current - previous) / seconds));
            }
            previous = current;
        }
        return result;
    }

    /**
     * Pods that existed at the same time, one value per bucket. Counting distinct names over a whole hour or day
     * would also count every pod that was replaced or finished in it. So each bucket is cut into short samples and
     * the page's aggregation picks from them: none = latest sample, avg = average, max = peak.
     * A bucket without data is left out (null in the series), it is not 0 pods.
     */
    private Map<String, Long> podsPerBucket(Query query, Window w) throws IOException {
        long days = Duration.between(w.start(), w.end()).toDays();
        // wider samples on long ranges keep the response below Elasticsearch's search.max_buckets
        long sampleSeconds = Math.min((long) w.seconds(), days <= 2 ? 60 : days <= 180 ? 300 : 3600);
        String sample = (sampleSeconds / 60) + "m";

        Aggregation samples = Aggregation.of(a -> a
                .dateHistogram(d -> d.field("@timestamp").fixedInterval(i -> i.time(sample))
                        .timeZone(CommonUtils.TIME_ZONE).minDocCount(1))
                .aggregations("d", cardinality(POD)));
        SearchResponse<Void> response = client.search(s -> s.index(index).ignoreUnavailable(true).size(0)
                        .query(query)
                        .aggregations("by_time", dateHistrogram(w.interval(), w.start(), w.end(), Map.of("samples", samples))),
                Void.class);

        Map<String, Long> result = new TreeMap<>();
        if (!response.aggregations().containsKey("by_time")) return result;
        for (DateHistogramBucket b : response.aggregations().get("by_time").dateHistogram().buckets().array()) {
            List<Long> counts = b.aggregations().get("samples").dateHistogram().buckets().array().stream()
                    .map(x -> x.aggregations().get("d").cardinality().value())
                    .toList();
            if (counts.isEmpty()) continue;
            long value = switch (w.aggregation()) {
                case "max" -> Collections.max(counts);
                case "avg" -> Math.round(counts.stream().mapToLong(Long::longValue).average().orElse(0));
                default -> counts.get(counts.size() - 1);
            };
            result.put(CommonUtils.bucketKey(b.key(), w.interval()), value);
        }
        return result;
    }

    private Map<String, Long> distinctPerBucket(Query query, String field, Window w) throws IOException {
        SearchResponse<Void> response = client.search(s -> s.index(index).ignoreUnavailable(true).size(0)
                        .query(query)
                        .aggregations("by_time", dateHistrogram(w.interval(), w.start(), w.end(), Map.of("d", cardinality(field)))),
                Void.class);
        Map<String, Long> result = new TreeMap<>();
        if (response.aggregations().containsKey("by_time")) {
            for (DateHistogramBucket b : response.aggregations().get("by_time").dateHistogram().buckets().array()) {
                result.put(CommonUtils.bucketKey(b.key(), w.interval()), b.aggregations().get("d").cardinality().value());
            }
        }
        return result;
    }

    /** Top pods by one column; "outputName" is the key used in the response. */
    private List<Map<String, Object>> top(List<Map<String, Object>> pods, String column, String outputName, double divisor) {
        return pods.stream()
                .filter(p -> number(p.get(column)) != null)
                .sorted((a, b) -> Double.compare(number(b.get(column)), number(a.get(column))))
                .limit(TOP)
                .map(p -> {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("namespace", p.get("namespace"));
                    row.put("pod", p.get("name"));
                    row.put(outputName, round(number(p.get(column)) / divisor));
                    return row;
                }).toList();
    }

    private List<Map<String, Object>> finish(Map<String, Map<String, Object>> points, Window w, List<String> names) {
        List<Map<String, Object>> series = CommonUtils.fillMissingBuckets(new ArrayList<>(points.values()),
                w.start(), w.end(), w.interval());
        series.forEach(p -> names.forEach(n -> p.putIfAbsent(n, null)));
        series.removeIf(p -> !w.buckets().isShown(bucketStart((String) p.get("time_bucket"))));
        series.forEach(p -> p.put("partial", w.buckets().isPartial(bucketStart((String) p.get("time_bucket")))));

        while (!series.isEmpty() && names.stream().allMatch(n -> series.get(series.size()-1).get(n)==null)){
            series.remove(series.size()-1);
        }
        return series;
    }

    /** Start of a bucket key: yyyyMMdd, yyyyMMddHH or yyyyMMddHHmm. */
    private static Instant bucketStart(String key) {
        return CommonUtils.parseInstant((key + "0000").substring(0, 12));
    }

    private static List<Map<String, Object>> liveContainers(List<Map<String, Object>> containers) {
        return containers.stream()
                .filter(c -> !"init".equals(c.get("type")) && !"Terminated".equals(c.get("state"))).toList();
    }

    private static boolean positive(Double value) {
        return value != null && value > 0;
    }

    /** "2/3" = how many containers define the value. */
    private static String coverage(List<Map<String, Object>> containers, String key) {
        if (containers.isEmpty()) return null;
        long defined = containers.stream().filter(c -> number(c.get(key)) != null).count();
        return defined + "/" + containers.size();
    }

}