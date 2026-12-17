package com.apmosys.kubernetes.service;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregate;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.aggregations.TopMetricsValue;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import co.elastic.clients.json.JsonData;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.ServiceResponse;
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


import static com.apmosys.kubernetes.util.EsQueryService.*;

@Service
@RequiredArgsConstructor
public class ClusterInventoryService {

    private final ElasticsearchClient client;
    private final AlertTriggerService alertTriggerService;
    private final ClusterResolver clusterResolver;
    private final K8sCountService countService;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    @Value("${k8s.cluster.field:host.name}")
    private String clusterField;

    @Value("${k8s.inventory.lookback-minutes:1440}")
    private long lookbackMinutes;

    @Value("${k8s.snapshot.window-minutes:5}")
    private long snapshotWindowMinutes;

    @Value("${k8s.telemetry.stale-after-minutes:5}")
    private long staleAfterMinutes;

    private static final String DS_STATE_NODE = "kubernetes.state_node";
    private static final String DS_NODE = "kubernetes.node";
    /** Status of an application that has no nodes or sent no telemetry: neither Healthy nor Issues. */
    private static final String STATUS_NO_DATA = "No data";
    /** Runs the node / usage query of every cluster side by side. */
    private static final ExecutorService QUERY_POOL = Executors.newFixedThreadPool(8);

    // ------------------------------------------------------------------ public API

    public ServiceResponse getClusters(String st, String et) throws IOException {
        return getClusters(st, et, null);
    }

    /**
     * @param appIds application ids (from getFullApplicationData). When given, one row per application is
     *               returned, including applications with no nodes or no telemetry in the window. When null or
     *               empty, the clusters that report telemetry are returned, as before.
     */
    public ServiceResponse getClusters(String st, String et, List<Integer> appIds) throws IOException {
        Instant end = (et == null || et.isBlank()) ? Instant.now() : CommonUtils.parseInstant(et);
        Instant start = (st == null || st.isBlank()) ? end.minus(Duration.ofMinutes(lookbackMinutes)) : CommonUtils.parseInstant(st);

        Map<String, Instant> lastSeenByHost = discoverHosts(start, end);

        // A cluster is the set of hosts that MySQL lists for it, the same as on every other page
        Map<String, List<String>> hostsByCluster = new LinkedHashMap<>();
        Map<String, Instant> lastSeenByCluster = new LinkedHashMap<>();
        boolean byApps = appIds != null && !appIds.isEmpty();
        List<ClusterResolver.ClusterApp> requestedApps = byApps ? clusterResolver.applications(appIds) : List.of();
        Map<String, Integer> appIdByCluster = new HashMap<>();
        if (byApps) {
            for (ClusterResolver.ClusterApp app : requestedApps) {
                appIdByCluster.putIfAbsent(app.name(), app.appId());
                app.hosts().stream().map(lastSeenByHost::get).filter(Objects::nonNull).max(Comparator.naturalOrder())
                        .ifPresent(lastSeen -> {
                            hostsByCluster.put(app.name(), app.hosts());
                            lastSeenByCluster.put(app.name(), lastSeen);
                        });
            }
        } else {
            for (String cluster : clusterResolver.structure().keySet()) {
                List<String> hosts = clusterResolver.cluster(cluster).hosts();
                hosts.stream().map(lastSeenByHost::get).filter(Objects::nonNull).max(Comparator.naturalOrder())
                        .ifPresent(lastSeen -> {
                            hostsByCluster.put(cluster, hosts);
                            lastSeenByCluster.put(cluster, lastSeen);
                        });
            }
        }
        // alerts are read for every requested application, so an application without nodes still shows its alerts
        Set<String> alertNames = new HashSet<>(lastSeenByCluster.keySet());
        requestedApps.forEach(app -> alertNames.add(app.name()));
        Map<String, Map<String, Long>> openAlerts = alertTriggerService.getOpenAlertSeverityCounts(alertNames);

        // nodes, usage and pressure: one query per cluster, all started together
        Map<String, CompletableFuture<Map<String, Object>>> tasks = new LinkedHashMap<>();
        lastSeenByCluster.forEach((cluster, lastSeen) -> tasks.put(cluster, CompletableFuture.supplyAsync(() -> {
            try {
                return buildClusterRow(cluster, hostsByCluster.get(cluster), lastSeen,
                        openAlerts.getOrDefault(cluster, Map.of()));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }, QUERY_POOL)));

        // namespaces, workloads, services and pods: taken from K8sCountService, so they match the other pages
        Map<Object, Map<String, Object>> counts = new HashMap<>();
        countService.getClustersCounts(CommonUtils.dateTimeFormatter.format(start),
                CommonUtils.dateTimeFormatter.format(end)).forEach(c -> counts.put(c.get("cluster"), c));

        List<Map<String, Object>> clusters = new ArrayList<>();
        for (Map.Entry<String, CompletableFuture<Map<String, Object>>> task : tasks.entrySet()) {
            Map<String, Object> row = await(task.getValue());
            Map<String, Object> count = counts.getOrDefault(task.getKey(), Map.of());
            for (String key : List.of("namespaces", "workloads", "workloadBreakdown", "services", "pods")) {
                row.put(key, count.get(key));
            }
            if (count.isEmpty()) {
                // an application chosen by id that the cluster list (type AKS, active) does not know: the summary
                // reads these as numbers, so they are 0 instead of missing
                for (String key : List.of("namespaces", "workloads", "services", "pods")) row.put(key, 0);
            }
            if (appIdByCluster.containsKey(task.getKey())) row.put("appId", appIdByCluster.get(task.getKey()));
            clusters.add(row);
        }
        // applications with no nodes, or whose nodes sent nothing in the window
        for (ClusterResolver.ClusterApp app : requestedApps) {
            if (!lastSeenByCluster.containsKey(app.name())) {
                clusters.add(buildEmptyClusterRow(app, openAlerts.getOrDefault(app.name(), Map.of())));
            }
        }
        clusters.sort(Comparator.comparing(c -> String.valueOf(c.get("name"))));

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("summary", buildSummary(clusters));
        result.put("clusters", clusters);
        result.put("window", Map.of("st", start.toString(), "et", end.toString()));

        ServiceResponse response = new ServiceResponse();
        response.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        response.setServiceResponse(result);
        return response;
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

    // ------------------------------------------------------------------ phase 1: discover

    private Map<String, Instant> discoverHosts(Instant start, Instant end) throws IOException {
        SearchRequest req = SearchRequest.of(s -> s.index(index)
                .size(0)
                .query(q -> q.bool(b -> b
                        .filter(timerangeFilter(start, end))
                        .filter(f -> f.term(t -> t.field("event.module").value("kubernetes")))))
                .aggregations("clusters", a -> a
                        .terms(t -> t.field(clusterField).size(500))
                        .aggregations("lastSeen", max("@timestamp"))));

        SearchResponse<Void> resp = client.search(req, Void.class);

        Map<String, Instant> out = new LinkedHashMap<>();
        for (StringTermsBucket b : resp.aggregations().get("clusters").sterms().buckets().array()) {
            Double ts = b.aggregations().get("lastSeen").max().value();
            if (ts == null || ts.isNaN()) continue;
            out.put(b.key().stringValue(), Instant.ofEpochMilli(ts.longValue()));
        }
        return out;
    }

    // ------------------------------------------------------------------ phase 2: snapshot

    private Map<String, Object> buildClusterRow(String cluster, List<String> hosts, Instant lastSeen,
                                                Map<String, Long> alerts) throws IOException {
        Instant snapEnd = lastSeen.plusSeconds(1);
        Instant snapStart = lastSeen.minus(Duration.ofMinutes(snapshotWindowMinutes));

        Map<String, Aggregation> aggs = new LinkedHashMap<>();

        // Per-node desired state from kube-state-metrics.
        aggs.put("stateNodes", inDataset(DS_STATE_NODE, Map.of(
                "byNode", Aggregation.of(a -> a
                        .terms(t -> t.field("kubernetes.node.name").size(1000))
                        .aggregations("latest", latestOf(
                                "kubernetes.node.status.ready",
                                "kubernetes.node.status.memory_pressure",
                                "kubernetes.node.status.disk_pressure",
                                "kubernetes.node.status.pid_pressure",
                                "kubernetes.node.cpu.capacity.cores",
                                "kubernetes.node.cpu.allocatable.cores",
                                "kubernetes.node.memory.allocatable.bytes",
                                "kubernetes.node.kubelet.version"))),
                "labels", Aggregation.of(a -> a.topHits(th -> th
                        .size(1)
                        .sort(so -> so.field(f -> f.field("@timestamp").order(SortOrder.Desc)))
                        .source(src -> src.filter(sf -> sf.includes("kubernetes.labels", "kubernetes.node.labels")))))
        )));

        // Per-node actual usage from kubelet /stats/summary.
        aggs.put("usageNodes", inDataset(DS_NODE, Map.of(
                "byNode", Aggregation.of(a -> a
                        .terms(t -> t.field("kubernetes.node.name").size(1000))
                        .aggregations("latest", latestOf(
                                "kubernetes.node.cpu.usage.nanocores",
                                "kubernetes.node.memory.workingset.bytes",
                                "kubernetes.node.fs.used.bytes",
                                "kubernetes.node.fs.capacity.bytes")))
        )));

        SearchRequest req = SearchRequest.of(s -> s.index(index)
                .size(0)
                .query(q -> q.bool(b -> b
                        .filter(f -> f.terms(t -> t.field(clusterField)
                                .terms(v -> v.value(hosts.stream().map(FieldValue::of).toList()))))
                        .filter(timerangeFilter(snapStart, snapEnd))))
                .aggregations(aggs));

        SearchResponse<Void> resp = client.search(req, Void.class);
        Map<String, Aggregate> r = resp.aggregations();

        // ---- nodes: desired state
        List<StringTermsBucket> stateNodeBuckets = r.get("stateNodes").filter().aggregations()
                .get("byNode").sterms().buckets().array();
        int nodeCount = stateNodeBuckets.size();
        int notReady = 0, memPressureNodes = 0, diskPressureNodes = 0, pidPressureNodes = 0;
        double cpuCapacity = 0, cpuAllocatable = 0, memAllocatable = 0;
        String version = null;
        for (StringTermsBucket nb : stateNodeBuckets) {
            Map<String, FieldValue> m = latestValues(nb);
            if (!"true".equalsIgnoreCase(asString(m.get("kubernetes.node.status.ready")))) notReady++;
            if ("true".equalsIgnoreCase(asString(m.get("kubernetes.node.status.memory_pressure")))) memPressureNodes++;
            if ("true".equalsIgnoreCase(asString(m.get("kubernetes.node.status.disk_pressure")))) diskPressureNodes++;
            if ("true".equalsIgnoreCase(asString(m.get("kubernetes.node.status.pid_pressure")))) pidPressureNodes++;
            cpuCapacity += asDouble(m.get("kubernetes.node.cpu.capacity.cores"));
            cpuAllocatable += asDouble(m.get("kubernetes.node.cpu.allocatable.cores"));
            memAllocatable += asDouble(m.get("kubernetes.node.memory.allocatable.bytes"));
            if (version == null) version = asString(m.get("kubernetes.node.kubelet.version"));
        }

        // ---- nodes: actual usage
        double cpuUsedCores = 0, memUsed = 0, fsUsed = 0, fsCapacity = 0;
        for (StringTermsBucket nb : r.get("usageNodes").filter().aggregations()
                .get("byNode").sterms().buckets().array()) {
            Map<String, FieldValue> m = latestValues(nb);
            cpuUsedCores += asDouble(m.get("kubernetes.node.cpu.usage.nanocores")) / 1e9;
            memUsed += asDouble(m.get("kubernetes.node.memory.workingset.bytes"));
            fsUsed += asDouble(m.get("kubernetes.node.fs.used.bytes"));
            fsCapacity += asDouble(m.get("kubernetes.node.fs.capacity.bytes"));
        }

        Double cpuPct = pct(cpuUsedCores, cpuAllocatable > 0 ? cpuAllocatable : cpuCapacity);
        Double memPct = pct(memUsed, memAllocatable);
        Double diskPct = pct(fsUsed, fsCapacity);

        // Same rule as the node page: only the conditions Kubernetes reports, no usage threshold.
        // Kubernetes has no CPU pressure condition.
        boolean cpuPressure = false;
        boolean memPressure = memPressureNodes > 0;
        boolean diskPressure = diskPressureNodes > 0;

        // ---- provider guessed from node labels
        Map<String, Object> labels = extractLabels(r.get("stateNodes"));
        String[] provider = inferProvider(labels);

        // ---- telemetry + health
        boolean stale = Duration.between(lastSeen, Instant.now()).toMinutes() > staleAfterMinutes;
        boolean issues = stale || notReady > 0 || memPressureNodes > 0 || diskPressureNodes > 0 || pidPressureNodes > 0;

        List<String> issueReasons = new ArrayList<>();
        if (stale) issueReasons.add("Telemetry stale");
        if (notReady > 0) issueReasons.add(notReady + " node(s) not ready");
        if (memPressureNodes > 0) issueReasons.add("Memory pressure on " + memPressureNodes + " node(s)");
        if (diskPressureNodes > 0) issueReasons.add("Disk pressure on " + diskPressureNodes + " node(s)");
        if (pidPressureNodes > 0) issueReasons.add("PID pressure on " + pidPressureNodes + " node(s)");

        // ---- row, shaped like the frontend's Cluster interface
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("name", cluster);
        row.put("meta", provider[3]);                // no environment field in data yet
        row.put("environment", null);                // skipped: not in data
        row.put("status", issues ? "Issues" : "Healthy");
        row.put("statusReasons", issueReasons);
        row.put("provider", provider[0]);
        row.put("providerIcon", provider[1]);
        row.put("clusterIcon", provider[2]);
        row.put("applicationTechnology", provider[3]);
        row.put("version", version);
        row.put("namespaces", null);             // the five counts are filled in by getClusters
        row.put("workloads", null);
        row.put("workloadBreakdown", null);
        row.put("services", null);
        row.put("nodes", nodeCount);
        row.put("pods", null);
        long critical = alerts.getOrDefault("critical", 0L);
        long warning = alerts.getOrDefault("warning", 0L);
        long normal = alerts.getOrDefault("normal", 0L);
        row.put("alertsCount", critical + warning + normal);   // open alerts only; 0 when the cluster has none
        row.put("alertsCritical", critical);
        row.put("alertsWarning", warning);
        row.put("alertsNormal", normal);
        row.put("alerts", mapOf("critical", critical, "warning", warning, "normal", normal,
                "total", critical + warning + normal));
        row.put("alertsDetail", alertsDetail(critical, warning, normal));
        row.put("resourcePressure", pressure(cpuPressure, memPressure, diskPressure, cpuPct, memPct, diskPct));
        row.put("usage", mapOf(
                "cpuPct", cpuPct, "memoryPct", memPct, "diskPct", diskPct,
                "cpuUsedCores", round2(cpuUsedCores), "cpuAllocatableCores", round2(cpuAllocatable),
                "memoryUsedBytes", (long) memUsed, "memoryAllocatableBytes", (long) memAllocatable));
        row.put("pressureFlags", Map.of("cpu", cpuPressure, "memory", memPressure, "disk", diskPressure));
        row.put("telemetry", stale ? "Stale" : "Reporting");
        row.put("lastSeen", lastSeen.toString());
        return row;
    }

    /**
     * Row for an application that has no nodes, or whose nodes sent no telemetry in the window. It has the same
     * keys as a normal row (the summary and the frontend read all of them), with zero counts and no usage.
     * Its status is "No data" (not "Healthy" and not "Issues"): nothing is known about it, so it is not judged;
     * statusReasons says why.
     */
    private Map<String, Object> buildEmptyClusterRow(ClusterResolver.ClusterApp app, Map<String, Long> alerts) {
        boolean noNodes = app.nodeCount() == 0;
        String reason = noNodes ? "No nodes registered" : "No telemetry received in the selected window";
        long critical = alerts.getOrDefault("critical", 0L);
        long warning = alerts.getOrDefault("warning", 0L);
        long normal = alerts.getOrDefault("normal", 0L);

        Map<String, Object> row = new LinkedHashMap<>();
        row.put("name", app.name());
        row.put("appId", app.appId());
        row.put("meta", noNodes ? "No nodes" : "No telemetry");
        row.put("environment", null);
        row.put("status", STATUS_NO_DATA);
        row.put("statusReasons", List.of(reason));
        row.put("provider", "Unknown");
        row.put("providerIcon", "generic");
        row.put("clusterIcon", "cube");
        row.put("applicationTechnology", null);
        row.put("version", null);
        row.put("namespaces", 0);
        row.put("workloads", 0);
        row.put("workloadBreakdown", null);
        row.put("services", 0);
        row.put("nodes", app.nodeCount());          // nodes registered for the application, not nodes seen in telemetry
        row.put("pods", 0);
        row.put("alertsCount", critical + warning + normal);
        row.put("alertsCritical", critical);
        row.put("alertsWarning", warning);
        row.put("alertsNormal", normal);
        row.put("alerts", mapOf("critical", critical, "warning", warning, "normal", normal,
                "total", critical + warning + normal));
        row.put("alertsDetail", alertsDetail(critical, warning, normal));
        row.put("resourcePressure", pressure(false, false, false, null, null, null));
        row.put("usage", mapOf("cpuPct", null, "memoryPct", null, "diskPct", null,
                "cpuUsedCores", null, "cpuAllocatableCores", null,
                "memoryUsedBytes", null, "memoryAllocatableBytes", null));
        row.put("pressureFlags", Map.of("cpu", false, "memory", false, "disk", false));
        row.put("telemetry", "No data");
        row.put("lastSeen", null);
        return row;
    }

    private Map<String, Object> buildSummary(List<Map<String, Object>> clusters) {
        long healthy = clusters.stream().filter(c -> "Healthy".equals(c.get("status"))).count();
        long noData = clusters.stream().filter(c -> STATUS_NO_DATA.equals(c.get("status"))).count();
        long nodes = clusters.stream().mapToLong(c -> ((Number) c.get("nodes")).longValue()).sum();
        long pods = clusters.stream().mapToLong(c -> ((Number) c.get("pods")).longValue()).sum();
        long cpu = 0, mem = 0, disk = 0, anyPressure = 0, stale = 0;
        for (Map<String, Object> c : clusters) {
            @SuppressWarnings("unchecked")
            Map<String, Boolean> f = (Map<String, Boolean>) c.get("pressureFlags");
            if (f.get("cpu")) cpu++;
            if (f.get("memory")) mem++;
            if (f.get("disk")) disk++;
            if (f.get("cpu") || f.get("memory") || f.get("disk")) anyPressure++;
            if ("Stale".equals(c.get("telemetry"))) stale++;
        }
        return mapOf(
                "totalClusters", clusters.size(),
                "healthyClusters", healthy,
                "issueClusters", clusters.size() - healthy - noData,
                "noDataClusters", noData,
                "totalNodes", nodes,
                "totalPods", pods,
                "resourcePressureClusters", anyPressure,
                "cpuPressureCount", cpu,
                "memoryPressureCount", mem,
                "diskPressureCount", disk,
                "staleTelemetryClusters", stale,
                // a cluster is "alerting" when it has an open Critical or Warning alert (Normal is informational)
                "alertingClusters", clusters.stream()
                        .filter(c -> ((Number) c.get("alertsCritical")).longValue()
                                + ((Number) c.get("alertsWarning")).longValue() > 0).count(),
                "criticalAlerts", clusters.stream().mapToLong(c -> ((Number) c.get("alertsCritical")).longValue()).sum(),
                "warningAlerts", clusters.stream().mapToLong(c -> ((Number) c.get("alertsWarning")).longValue()).sum(),
                "normalAlerts", clusters.stream().mapToLong(c -> ((Number) c.get("alertsNormal")).longValue()).sum());
    }

    // ------------------------------------------------------------------ agg builders

    private static Aggregation inDataset(String dataset, Map<String, Aggregation> sub) {
        return Aggregation.of(a -> a
                .filter(f -> f.term(t -> t.field("data_stream.dataset").value(dataset)))
                .aggregations(sub));
    }

    private static Aggregation latestOf(String... fields) {
        List<TopMetricsValue> metrics = Arrays.stream(fields)
                .map(f -> TopMetricsValue.of(v -> v.field(f)))
                .toList();
        return Aggregation.of(a -> a.topMetrics(tm -> tm
                .metrics(metrics)
                .size(1)
                .sort(s -> s.field(sf -> sf.field("@timestamp").order(SortOrder.Desc)))));
    }

    // ------------------------------------------------------------------ result helpers

    private static Map<String, FieldValue> latestValues(StringTermsBucket bucket) {
        var top = bucket.aggregations().get("latest").topMetrics().top();
        return top.isEmpty() ? Map.of() : top.get(0).metrics();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> extractLabels(Aggregate stateNodes) {
        List<Hit<JsonData>> hits = stateNodes.filter().aggregations().get("labels").topHits().hits().hits();
        if (hits.isEmpty() || hits.get(0).source() == null) return Map.of();
        Map<String, Object> src = hits.get(0).source().to(Map.class);
        Map<String, Object> k8s = (Map<String, Object>) src.getOrDefault("kubernetes", Map.of());
        Object labels = k8s.get("labels");
        if (labels == null && k8s.get("node") instanceof Map<?, ?> node) labels = node.get("labels");
        return labels instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
    }

    private static String[] inferProvider(Map<String, Object> labels) {
        Set<String> keys = labels.keySet();
        if (keys.stream().anyMatch(k -> k.startsWith("kubernetes_azure_com"))) return new String[]{"Azure", "azure", "aks", "Azure AKS"};
        if (keys.stream().anyMatch(k -> k.startsWith("eks_amazonaws_com"))) return new String[]{"AWS", "aws", "eks", "EKS"};
        if (keys.stream().anyMatch(k -> k.startsWith("cloud_google_com/gke"))) return new String[]{"GCP", "gcp", "gke", "GKE"};
        if (keys.stream().anyMatch(k -> k.startsWith("node_openshift_io"))) return new String[]{"Self-managed", "generic", "cube", "OpenShift"};
        return new String[]{"Self-managed", "generic", "cube", "Generic"};
    }

    private static Map<String, Object> pressure(boolean cpu, boolean mem, boolean disk, Double cpuPct, Double memPct, Double diskPct) {
        List<String> parts = new ArrayList<>();
        if (cpu) parts.add("CPU " + Math.round(cpuPct) + "%");
        if (mem) parts.add(memPct != null ? "Memory " + Math.round(memPct) + "%" : "Memory");
        if (disk) parts.add(diskPct != null ? "Disk " + Math.round(diskPct) + "%" : "Disk");
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("status", parts.isEmpty() ? "normal" : "pressure");
        m.put("text", parts.isEmpty() ? "Normal" : String.join(", ", parts));
        return m;
    }

    private static String asString(FieldValue v) {
        if (v == null || v.isNull()) return null;
        if (v.isString()) return v.stringValue();
        if (v.isBoolean()) return String.valueOf(v.booleanValue());
        if (v.isLong()) return String.valueOf(v.longValue());
        if (v.isDouble()) return String.valueOf(v.doubleValue());
        return null;
    }

    private static double asDouble(FieldValue v) {
        if (v == null || v.isNull()) return 0;
        if (v.isDouble()) return v.doubleValue();
        if (v.isLong()) return v.longValue();
        if (v.isString()) {
            try { return Double.parseDouble(v.stringValue()); } catch (NumberFormatException e) { return 0; }
        }
        return 0;
    }

    private static Double pct(double used, double total) {
        return total > 0 ? round2(used * 100.0 / total) : null;
    }

    private static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }

    /** Map.of() rejects nulls; this keeps insertion order and allows null for skipped fields. */
    /** "2 Critical, 1 Warning, 3 Normal" - only the severities that have alerts; "-" when there are none. */
    private static String alertsDetail(long critical, long warning, long normal) {
        List<String> parts = new ArrayList<>();
        if (critical > 0) parts.add(critical + " Critical");
        if (warning > 0) parts.add(warning + " Warning");
        if (normal > 0) parts.add(normal + " Normal");
        return parts.isEmpty() ? "-" : String.join(", ", parts);
    }

    private static Map<String, Object> mapOf(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
        return m;
    }
}