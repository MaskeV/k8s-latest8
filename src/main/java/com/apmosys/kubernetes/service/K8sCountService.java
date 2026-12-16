package com.apmosys.kubernetes.service;

import com.apmosys.kubernetes.util.Scope;
import com.apmosys.kubernetes.util.SnapshotCache;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import com.apmosys.kubernetes.service.table.*;
import com.apmosys.kubernetes.util.CommonUtils;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import static com.apmosys.kubernetes.util.EsQueryService.*;
import static com.apmosys.kubernetes.util.TableHelper.*;


@Service
@RequiredArgsConstructor
public class K8sCountService {

    private final ElasticsearchClient client;
    private final PodTableService podTableService;
    private final ContainerTableService containerTableService;
    private final NodeTableService nodeTableService;
    private final ServiceTableService serviceTableService;
    private final PvcTableService pvcTableService;
    private final NamespaceTableService namespaceTableService;
    private final WorkloadStateService workloadStateService;
    private final WorkloadTableService workloadTableService;
    private final ClusterResolver resolver;
    private final SnapshotCache cache;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    private static final double GIB = 1024d * 1024 * 1024;

    /**
     * Runs independent queries side by side. Only the request thread submits work here:
     * a task must never submit another task and wait for it, or a busy pool can deadlock.
     */
    private static final ExecutorService QUERY_POOL = Executors.newFixedThreadPool(24);

    /* ================================================================ cluster overview */

    /** Cluster overview tiles (kubernetes-clusters: clusterSummaryMap). */
    public Map<String, Object> getClusterCounts(Scope scope, String st, String et) throws IOException {
        var nodesTask = async(() -> nodeTableService.nodeStates(scope, st, et));
        var podsTask = async(() -> podPhases(scope, st, et, null));
        var deploymentsTask = async(() -> workloadStateService.getByKind(scope, st, et, null, "deployment"));
        var servicesTask = async(() -> serviceTableService.getServices(scope, st, et, null));
        var reportedTask = async(() -> reportedNamespaces(scope, st, et));
        var pvcsTask = async(() -> pvcTableService.getPvcs(scope, st, et, null));

        List<Map<String, Object>> nodes = await(nodesTask);
        List<Map<String, Object>> pods = await(podsTask);
        List<Map<String, Object>> deployments = await(deploymentsTask);
        List<Map<String, Object>> services = await(servicesTask);

        long notReadyNodes = nodes.stream().filter(n -> !isTrue(n.get("ready"))).count();
        long unhealthyDeployments = deployments.stream().filter(d -> !"Healthy".equals(d.get("status"))).count();

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("totalNodes", nodes.size());
        out.put("notReadyNodes", notReadyNodes);
        out.putAll(podPhaseCounts(pods));
        out.put("namespaces", namespaceCount(await(reportedTask), pods, services, deployments, await(pvcsTask)));
        out.put("deployments", deployments.size());
        out.put("deploymentsHealthy", deployments.size() - unhealthyDeployments);
        out.put("deploymentsUnhealthy", unhealthyDeployments);
        out.put("services", services.size());
        out.put("health", notReadyNodes == 0 && unhealthyDeployments == 0 ? "Healthy" : "Issues");
        return out;
    }

    /** Queries of one cluster row, already running. */
    private record ClusterTasks(String cluster,
                                CompletableFuture<List<Map<String, Object>>> nodes,
                                CompletableFuture<List<Map<String, Object>>> pods,
                                Map<String, CompletableFuture<List<Map<String, Object>>>> workloads,
                                CompletableFuture<List<Map<String, Object>>> services,
                                CompletableFuture<List<Map<String, Object>>> reported,
                                CompletableFuture<List<Map<String, Object>>> pvcs) {
    }

    /** Cluster list page: one row per cluster (clusters and their nodes come from MySQL). */
    public List<Map<String, Object>> getClustersCounts(String st, String et) throws IOException {
        // start the queries of ALL clusters first, then collect the results
        List<ClusterTasks> started = new ArrayList<>();
        for (String cluster : resolver.structure().keySet()) {
            Scope scope = resolver.cluster(cluster);
            Map<String, CompletableFuture<List<Map<String, Object>>>> workloads = new LinkedHashMap<>();
            for (String kind : WorkloadStateService.KINDS) {
                workloads.put(kind, async(() -> workloadStateService.getByKind(scope, st, et, null, kind)));
            }
            started.add(new ClusterTasks(cluster,
                    async(() -> nodeTableService.nodeStates(scope, st, et)),
                    async(() -> podPhases(scope, st, et, null)),
                    workloads,
                    async(() -> serviceTableService.getServices(scope, st, et, null)),
                    async(() -> reportedNamespaces(scope, st, et)),
                    async(() -> pvcTableService.getPvcs(scope, st, et, null))));
        }

        List<Map<String, Object>> result = new ArrayList<>();
        for (ClusterTasks t : started) {
            List<Map<String, Object>> nodes = await(t.nodes());
            List<Map<String, Object>> pods = await(t.pods());
            List<Map<String, Object>> services = await(t.services());
            List<Map<String, Object>> workloads = new ArrayList<>();
            for (var task : t.workloads().values()) workloads.addAll(await(task));

            long notReadyNodes = nodes.stream().filter(n -> !isTrue(n.get("ready"))).count();
            long degradedWorkloads = workloads.stream().filter(w -> "Degraded".equals(w.get("status"))).count();

            Map<String, Object> row = new LinkedHashMap<>();
            row.put("cluster", t.cluster());
            row.put("version", nodes.stream().map(n -> n.get("version")).filter(Objects::nonNull).findFirst().orElse(null));
            row.put("nodes", nodes.size());
            row.put("namespaces", namespaceCount(await(t.reported()), pods, services,
                    await(t.workloads().get("Deployment")), await(t.pvcs())));
            row.put("workloads", workloads.size());
            row.put("services", services.size());
            row.put("pods", pods.size());
            row.put("health", nodes.isEmpty() ? null : notReadyNodes == 0 && degradedWorkloads == 0 ? "Healthy" : "Issues");
            result.add(row);
        }
        return result;
    }

    /** Pods with only their phase: one query, instead of the four that the pod table needs. */
    private List<Map<String, Object>> podPhases(Scope scope, String st, String et,
                                                List<String> namespaces) throws IOException {
        return cache.rows(SnapshotCache.key("podPhases", scope, st, et, namespaces, null), () -> {
            List<Map<String, Object>> rows = latestRows(client, index, scope, st, et, "kubernetes.state_pod",
                    namespaces, null,
                    keys("namespace", "kubernetes.namespace", "name", "kubernetes.pod.name"),
                    Map.of("status", "kubernetes.pod.status.phase"));
            rows.forEach(p -> p.put("status", capitalize(p.get("status"))));
            return rows;
        });
    }

    private List<Map<String, Object>> reportedNamespaces(Scope scope, String st, String et) throws IOException {
        return latestRows(client, index, scope, st, et, "kubernetes.state_namespace", null, null,
                keys("namespace", "kubernetes.namespace"), Map.of());
    }

    /**
     * Same sources as the namespace table: state_namespace only reports some namespaces, so every namespace
     * that has pods, services, deployments or PVCs is counted too.
     */
    @SafeVarargs
    private static long namespaceCount(List<Map<String, Object>>... sources) {
        Set<Object> names = new HashSet<>();
        for (List<Map<String, Object>> rows : sources) rows.forEach(r -> names.add(r.get("namespace")));
        names.remove(null);
        return names.size();
    }

    /* ================================================================ nodes */

    /** Nodes page cards, node health donut and node conditions. */
    public Map<String, Object> getNodesCounts(Scope scope, String st, String et) throws IOException {
        var statesTask = async(() -> nodeTableService.nodeStates(scope, st, et));
        var podsTask = async(() -> podTableService.getPods(scope, st, et, null, null));
        async(() -> containerTableService.getContainers(scope, st, et, null, null));   // warms the cache for getNodes
        List<Map<String, Object>> rows = nodeTableService.getNodes(scope, st, et);
        List<Map<String, Object>> states = await(statesTask);
        List<Map<String, Object>> pods = await(podsTask);

        int total = states.size();
        long ready = states.stream().filter(n -> isTrue(n.get("ready"))).count();
        long unknown = states.stream().filter(n -> n.get("ready") == null).count();
        long notReady = total - ready - unknown;
        long healthy = rows.stream().filter(n -> "Ready".equals(n.get("status"))).count();

        Double cpuAllocatable = sum(rows, "cpuAllocatableCores");
        Double memoryAllocatable = sum(rows, "memoryAllocatableBytes");
        Double podCapacity = sum(states, "podsAllocatable");
        long podsUsed = rows.stream().mapToLong(n -> longOf(n.get("podsUsed"))).sum();
        Double cpuUsed = usedFromPercent(rows, "cpuUsage", "cpuAllocatableCores");
        Double memoryUsed = usedFromPercent(rows, "memoryUsage", "memoryAllocatableBytes");
        Double cpuRequested = usedFromPercent(rows, "cpuRequests", "cpuAllocatableCores");

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("totalNodes", total);
        out.put("healthyNodes", healthy);
        out.put("healthyNodesPct", percent((double) healthy, (double) total));
        out.put("nodesWithIssues", total - healthy);
        out.put("nodesWithIssuesPct", percent((double) (total - healthy), (double) total));
        out.putAll(podPhaseCounts(pods));
        out.put("podCapacity", podCapacity == null ? null : podCapacity.longValue());
        out.put("podsUsed", podsUsed);
        out.put("podCapacityUtilizedPct", percent((double) podsUsed, podCapacity));

        out.put("cpuUsagePct", percent(cpuUsed, cpuAllocatable));
        out.put("cpuUsageUsedCores", round(cpuUsed));
        out.put("cpuAllocatableCores", round(cpuAllocatable));
        out.put("memoryUsagePct", percent(memoryUsed, memoryAllocatable));
        out.put("memoryUsedGiB", toGiB(memoryUsed));
        out.put("memoryAllocatableGiB", toGiB(memoryAllocatable));
        out.put("cpuRequestsPct", percent(cpuRequested, cpuAllocatable));
        out.put("cpuRequestsUsedCores", round(cpuRequested));

        out.put("nodeHealth", List.of(
                countItem("Ready", ready, total),
                countItem("NotReady", notReady, total),
                countItem("Unknown", unknown, total)));
        out.put("nodeConditions", List.of(
                conditionItem("Ready", states, "ready"),
                conditionItem("MemoryPressure", states, "memoryPressure"),
                conditionItem("DiskPressure", states, "diskPressure"),
                conditionItem("PIDPressure", states, "pidPressure")));
        return out;
    }

    /** Node details KPI cards. "node" is the node name. */
    public Map<String, Object> getNodeCounts(Scope scope, String st, String et) throws IOException {
        var statesTask = async(() -> nodeTableService.nodeStates(scope, st, et));
        var diskTask = async(() -> latestRows(client, index, scope, st, et, "kubernetes.node", null, null,
                keys("name", "kubernetes.node.name"),
                Map.of("usedBytes", "kubernetes.node.fs.used.bytes",
                        "capacityBytes", "kubernetes.node.fs.capacity.bytes")));
        Map<String, Object> row = nodeTableService.getNodes(scope, st, et).stream()
                .filter(n -> scope.node().equals(n.get("name"))).findFirst().orElse(Map.of());
        Map<String, Object> state = await(statesTask).stream()
                .filter(n -> scope.node().equals(n.get("name"))).findFirst().orElse(Map.of());
        Map<String, Object> disk = await(diskTask).stream().findFirst().orElse(Map.of());

        // 4 conditions we can see. Healthy = Ready true, pressures false.
        int known = 0, healthyConditions = 0;
        for (String c : List.of("ready", "memoryPressure", "diskPressure", "pidPressure")) {
            if (state.get(c) == null) continue;
            known++;
            if ("ready".equals(c) == isTrue(state.get(c))) healthyConditions++;
        }

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("cpuAllocatableCores", row.get("cpuAllocatableCores"));
        out.put("cpuUsagePct", row.get("cpuUsage"));
        out.put("memoryAllocatableBytes", row.get("memoryAllocatableBytes"));
        out.put("memoryUsagePct", row.get("memoryUsage"));
        out.put("podsCurrent", row.get("podsUsed"));
        out.put("podsAllocatable", row.get("podsTotal"));
        out.put("podsPct", percent(number(row.get("podsUsed")), number(row.get("podsTotal"))));
        out.put("networkInBps", null);      // node network counters are 0 on this cluster; needs rate calc
        out.put("networkOutBps", null);
        out.put("diskUsedBytes", disk.get("usedBytes"));
        out.put("diskCapacityBytes", disk.get("capacityBytes"));
        out.put("diskUsagePct", percent(number(disk.get("usedBytes")), number(disk.get("capacityBytes"))));
        out.put("conditionsHealthy", healthyConditions);
        out.put("conditionsTotal", known);
        out.put("conditionsStatus", known == 0 ? null : healthyConditions == known ? "All healthy" : "Issues");
        return out;
    }

    /* ================================================================ namespaces */

    /** Namespaces page stat tiles. */
    public Map<String, Object> getNamespacesCounts(Scope scope, String st, String et,
                                                   List<String> namespaces) throws IOException {
        var podsTask = async(() -> podTableService.getPods(scope, st, et, namespaces, null));
        var nodesTask = async(() -> nodeTableService.nodeStates(scope, st, et));
        async(() -> serviceTableService.getServices(scope, st, et, namespaces));   // these two warm the cache
        async(() -> pvcTableService.getPvcs(scope, st, et, namespaces));           // for getNamespaces
        // full list (pagination happens only in the table controller); needed for status and storage
        List<Map<String, Object>> rows = namespaceTableService.getNamespaces(scope, st, et, namespaces);
        List<Map<String, Object>> pods = await(podsTask);
        List<Map<String, Object>> nodes = await(nodesTask);

        int total = rows.size();
        long withIssues = rows.stream().filter(r -> !"Healthy".equals(r.get("status"))).count();
        Double cpuAllocatable = sum(nodes, "cpuAllocatable");
        Double memoryAllocatable = sum(nodes, "memoryAllocatable");
        Double podCapacity = sum(nodes, "podsAllocatable");
        Double millicores = sum(pods, "cpuMillicores");
        Double cpuUsed = millicores == null ? null : millicores / 1000;
        Double memoryUsed = sum(pods, "memoryBytes");
        long activePods = pods.stream().filter(p -> isActive(p.get("status"))).count();

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("totalNamespaces", total);
        out.put("namespacesWithIssues", withIssues);
        out.put("issuesPercent", percent((double) withIssues, (double) total));
        out.putAll(podPhaseCounts(pods));
        out.put("podsUsagePercent", percent((double) activePods, podCapacity));
        out.put("cpuUsagePercent", percent(cpuUsed, cpuAllocatable));
        out.put("cpuUsedCores", round(cpuUsed));
        out.put("cpuAllocatableCores", round(cpuAllocatable));
        out.put("memoryUsagePercent", percent(memoryUsed, memoryAllocatable));
        out.put("memoryUsedGiB", toGiB(memoryUsed));
        out.put("memoryAllocatableGiB", toGiB(memoryAllocatable));
        out.put("storageUsagePercent", null);   // PVC usage is not collected
        out.put("storageUsedGiB", null);
        out.put("storageRequestedGiB", toGiB(sum(rows, "storageRequestedBytes")));
        return out;
    }

    /** Namespace details stat cards. Pass one namespace in "namespaces". */
    public Map<String, Object> getNamespaceCounts(Scope scope, String st, String et,
                                                  List<String> namespaces) throws IOException {
        var podsTask = async(() -> podPhases(scope, st, et, namespaces));
        var workloadsTask = async(() -> workloadStateService.getWorkloads(scope, st, et, namespaces));
        var servicesTask = async(() -> serviceTableService.getServices(scope, st, et, namespaces));
        var pvcsTask = async(() -> pvcTableService.getPvcs(scope, st, et, namespaces));
        List<Map<String, Object>> pods = await(podsTask);
        List<Map<String, Object>> workloads = await(workloadsTask);
        List<Map<String, Object>> services = await(servicesTask);
        List<Map<String, Object>> pvcs = await(pvcsTask);

        List<Map<String, Object>> jobsAndCronJobs = new ArrayList<>(ofKind(workloads, "Job"));
        jobsAndCronJobs.addAll(ofKind(workloads, "CronJob"));

        Map<String, Object> out = new LinkedHashMap<>();
        Map<String, Object> podCounts = podPhaseCounts(pods);
        podCounts.put("pct", percent(number(podCounts.get("podsRunning")), number(podCounts.get("totalPods"))));
        out.put("pods", podCounts);
        out.put("deployments", readyOf(ofKind(workloads, "Deployment")));
        out.put("statefulSets", readyOf(ofKind(workloads, "StatefulSet")));
        out.put("daemonSets", readyOf(ofKind(workloads, "DaemonSet")));
        out.put("jobsCronJobs", readyOf(jobsAndCronJobs));

        Map<String, Long> byType = services.stream().collect(Collectors.groupingBy(
                s -> String.valueOf(s.get("type")), TreeMap::new, Collectors.counting()));
        out.put("services", Map.of("total", services.size(), "byType", byType));

        Map<String, Object> pvc = new LinkedHashMap<>();
        pvc.put("total", pvcs.size());
        pvc.put("bound", pvcs.stream().filter(p -> "Bound".equalsIgnoreCase(String.valueOf(p.get("status")))).count());
        pvc.put("requestedGiB", toGiB(sum(pvcs, "requestedBytes")));
        pvc.put("capacityGiB", toGiB(sum(pvcs, "capacityBytes")));
        pvc.put("usedGiB", null);      // not collected per claim
        pvc.put("usedPct", null);
        out.put("pvcs", pvc);
        return out;
    }

    /* ================================================================ workloads */

    /** Workloads page: stat cards, type tabs, status bars, workloads per namespace. */
    public Map<String, Object> getWorkloadsCounts(Scope scope, String st, String et,
                                                  List<String> namespaces) throws IOException {
        var workloadsTask = async(() -> workloadStateService.getWorkloads(scope, st, et, namespaces));
        var podsTask = async(() -> podPhases(scope, st, et, namespaces));
        List<Map<String, Object>> workloads = await(workloadsTask);
        List<Map<String, Object>> pods = await(podsTask);

        int total = workloads.size();
        Map<String, Long> byStatus = countBy(workloads, "status",
                List.of("Healthy", "Degraded", "Updating", "Completed"));
        Map<String, Long> byType = countBy(workloads, "kind", WorkloadStateService.KINDS);
        Map<String, Long> byNamespace = workloads.stream().collect(Collectors.groupingBy(
                w -> String.valueOf(w.get("namespace")), Collectors.counting()));

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("totalWorkloads", total);
        out.put("healthyWorkloads", byStatus.get("Healthy") + byStatus.get("Completed"));
        out.put("healthyPct", percent((double) (byStatus.get("Healthy") + byStatus.get("Completed")), (double) total));
        out.put("workloadsWithIssues", byStatus.get("Degraded"));
        out.put("issuesPct", percent((double) byStatus.get("Degraded"), (double) total));
        out.put("updatingWorkloads", byStatus.get("Updating"));
        out.put("updatingPct", percent((double) byStatus.get("Updating"), (double) total));
        out.putAll(podPhaseCounts(pods));
        out.put("byType", byType);
        out.put("byStatus", byStatus);
        out.put("byNamespace", byNamespace.entrySet().stream()
                .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                .map(e -> Map.<String, Object>of("name", e.getKey(), "workloads", e.getValue()))
                .toList());
        return out;
    }

    /** Workload details KPI cards. namespaces = [namespace], kind = Deployment | DaemonSet | ..., name = workload name. */
    public Map<String, Object> getWorkloadCounts(Scope scope, String st, String et,
                                                 List<String> namespaces, String kind, String name) throws IOException {
        var workloadsTask = async(() -> workloadStateService.getWorkloads(scope, st, et, namespaces));
        var podsTask = async(() -> workloadTableService.getWorkloadPods(scope, st, et, namespaces.get(0), name, kind));
        Map<String, Object> workload = await(workloadsTask).stream()
                .filter(w -> kind.equalsIgnoreCase(String.valueOf(w.get("kind"))) && name.equals(w.get("name")))
                .findFirst().orElse(null);
        List<Map<String, Object>> pods = await(podsTask);

        Double millicores = sum(pods, "cpuMillicores");
        Double memory = sum(pods, "memoryBytes");
        Double restarts = sum(pods, "restarts");

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("found", workload != null);
        out.put("replicasReady", workload == null ? null : workload.get("ready"));
        out.put("replicasDesired", workload == null ? null : workload.get("desired"));
        out.putAll(podPhaseCounts(pods));
        out.put("cpuMillicoresTotal", round(millicores));
        out.put("cpuMillicoresAvgPerPod", pods.isEmpty() || millicores == null ? null : round(millicores / pods.size()));
        out.put("memoryBytesTotal", memory);
        out.put("memoryBytesAvgPerPod", pods.isEmpty() || memory == null ? null : Math.round(memory / pods.size()));
        out.put("cpuChangePct", null);      // "vs last 2h" needs a second query; next batch
        out.put("memoryChangePct", null);
        out.put("restartsTotal", restarts == null ? 0 : restarts.longValue());
        out.put("status", workload == null ? null : workload.get("status"));
        out.put("statusReason", workload == null ? null : workload.get("statusReason"));
        return out;
    }

    /* ================================================================ pod */

    /** Pod details summary. namespaces = [namespace], pods = [pod name]. */
    public Map<String, Object> getPodCounts(Scope scope, String st, String et,
                                            List<String> namespaces, List<String> pods) throws IOException {
        var podsTask = async(() -> podTableService.getPods(scope, st, et, namespaces, pods));
        var containersTask = async(() -> containerTableService.getContainers(scope, st, et, namespaces, pods));
        var restartsTask = async(() -> restartsInWindow(scope, st, et, namespaces, pods));
        Map<String, Object> pod = await(podsTask).stream().findFirst().orElse(Map.of());
        List<Map<String, Object>> containers = await(containersTask).stream().filter(c -> !"init".equals(c.get("type"))).toList();
        long ready = containers.stream().filter(c -> isTrue(c.get("isReady"))).count();
        Double restarts = sum(containers, "restarts");

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("containersReady", ready);
        out.put("containersTotal", containers.size());
        out.put("status", pod.get("status"));
        out.put("statusDetail", containers.isEmpty() ? null : ready == containers.size() ? "Ready" : "Not ready");
        out.put("restartsTotal", restarts == null ? 0 : restarts.longValue());
        out.put("restartsInWindow", await(restartsTask));
        return out;
    }

    /** Restarts that happened between st and et: (max - min) of each container's restart counter. */
    private long restartsInWindow(Scope scope, String st, String et,
                                  List<String> namespaces, List<String> pods) throws IOException {
        SearchResponse<Void> response = client.search(s -> s.index(index)
                .size(0)
                .query(tableQuery(scope, CommonUtils.parseInstant(st), CommonUtils.parseInstant(et),
                        "kubernetes.state_container", namespaces, pods))
                .aggregations("containers", terms("kubernetes.container.id", 1000, Map.of(
                        "max", max("kubernetes.container.status.restarts"),
                        "min", min("kubernetes.container.status.restarts")))), Void.class);

        Aggregate containers = response.aggregations().get("containers");
        if (containers == null || !containers.isSterms()) return 0;
        long total = 0;
        for (StringTermsBucket b : containers.sterms().buckets().array()) {
            double max = b.aggregations().get("max").max().value();
            double min = b.aggregations().get("min").min().value();
            if (!Double.isNaN(max) && !Double.isNaN(min) && !Double.isInfinite(max) && !Double.isInfinite(min)) {
                total += (long) (max - min);
            }
        }
        return total;
    }

    /* ================================================================ helpers */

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

    /** totalPods, podsRunning, podsPending, podsFailed, podsSucceeded, podsUnknown */
    private static Map<String, Object> podPhaseCounts(List<Map<String, Object>> pods) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("totalPods", pods.size());
        for (String phase : List.of("Running", "Pending", "Failed", "Succeeded", "Unknown")) {
            out.put("pods" + phase, pods.stream().filter(p -> phase.equals(p.get("status"))).count());
        }
        return out;
    }

    private static boolean isActive(Object status) {
        return !"Succeeded".equals(status) && !"Failed".equals(status);
    }

    private static List<Map<String, Object>> ofKind(List<Map<String, Object>> workloads, String kind) {
        return workloads.stream().filter(w -> kind.equals(w.get("kind"))).toList();
    }

    /** { ready, total, status } — ready counts Healthy and Completed workloads. */
    private static Map<String, Object> readyOf(List<Map<String, Object>> workloads) {
        long ready = workloads.stream()
                .filter(w -> "Healthy".equals(w.get("status")) || "Completed".equals(w.get("status"))).count();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("ready", ready);
        out.put("total", workloads.size());
        out.put("pct", percent((double) ready, (double) workloads.size()));
        out.put("status", workloads.isEmpty() ? null : ready == workloads.size() ? "Ready" : "Issues");
        return out;
    }

    /** Count rows per value of "field", keeping every expected value (0 when absent). */
    private static Map<String, Long> countBy(List<Map<String, Object>> rows, String field, List<String> expected) {
        Map<String, Long> out = new LinkedHashMap<>();
        expected.forEach(v -> out.put(v, 0L));
        rows.forEach(r -> out.merge(String.valueOf(r.get(field)), 1L, Long::sum));
        return out;
    }

    private static Map<String, Object> countItem(String label, long count, int total) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("label", label);
        m.put("count", count);
        m.put("total", total);
        m.put("pct", percent((double) count, (double) total));
        return m;
    }

    /** Frontend shape { label, ready, total }: "ready" = number of nodes where the condition is true. */
    private static Map<String, Object> conditionItem(String label, List<Map<String, Object>> states, String field) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("label", label);
        m.put("ready", states.stream().filter(s -> isTrue(s.get(field))).count());
        m.put("total", states.size());
        return m;
    }

    /** Sum over nodes of (percent / 100 * allocatable). */
    private static Double usedFromPercent(List<Map<String, Object>> rows, String pctField, String allocatableField) {
        Double total = null;
        for (Map<String, Object> r : rows) {
            Double pct = number(r.get(pctField));
            Double alloc = number(r.get(allocatableField));
            if (pct != null && alloc != null) total = (total == null ? 0 : total) + pct / 100 * alloc;
        }
        return total;
    }

    private static Double toGiB(Double bytes) {
        return bytes == null ? null : round(bytes / GIB);
    }

    private static long longOf(Object value) {
        Double d = number(value);
        return d == null ? 0 : d.longValue();
    }
}
