package com.apmosys.kubernetes.service.table;



import com.apmosys.kubernetes.util.Scope;
import com.apmosys.kubernetes.util.SnapshotCache;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;

import static com.apmosys.kubernetes.util.TableHelper.*;

@Service
@RequiredArgsConstructor
public class PodTableService {

    private final ElasticsearchClient client;
    private final ContainerTableService containerTableService;
    private final SnapshotCache cache;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    /** Cached for a few seconds: every page asks for the same pods in several APIs at once. */
    public List<Map<String, Object>> getPods(Scope scope, String st, String et,
                                             List<String> namespaces, List<String> pods) throws IOException {
        return cache.rows(SnapshotCache.key("pods", scope, st, et, namespaces, pods),
                () -> loadPods(scope, st, et, namespaces, pods));
    }

    private List<Map<String, Object>> loadPods(Scope scope, String st, String et,
                                               List<String> namespaces, List<String> pods) throws IOException {

        LinkedHashMap<String, String> keys = keys(
                "namespace", "kubernetes.namespace",
                "name", "kubernetes.pod.name");

        List<Map<String, Object>> rows = latestRows(client, index, scope, st, et,
                "kubernetes.state_pod", namespaces, pods, keys,
                Map.of("status", "kubernetes.pod.status.phase",
                        "ip", "kubernetes.pod.ip",
                        "node", "kubernetes.node.name",
                        "replicaSet", "kubernetes.replicaset.name"));

        Map<String, Map<String, Object>> usage = indexBy(latestRows(client, index, scope, st, et,
                        "kubernetes.pod", namespaces, pods, keys,
                        Map.of("cpuNanocores", "kubernetes.pod.cpu.usage.nanocores",
                                "memoryBytes", "kubernetes.pod.memory.working_set.bytes",
                                "startTime", "kubernetes.pod.start_time")),
                "namespace", "name");

        // ready count and restarts come from the pod's containers
        Map<String, List<Map<String, Object>>> containers = new HashMap<>();
        for (Map<String, Object> c : containerTableService.getContainers(scope, st, et, namespaces, pods)) {
            if (!"init".equals(c.get("type"))) {
                containers.computeIfAbsent(id(c, "namespace", "pod"), k -> new ArrayList<>()).add(c);
            }
        }

        for (Map<String, Object> pod : rows) {
            Map<String, Object> u = usage.getOrDefault(id(pod, "namespace", "name"), Map.of());
            List<Map<String, Object>> own = containers.getOrDefault(id(pod, "namespace", "name"), List.of());
            Double nanocores = number(u.get("cpuNanocores"));
            Double restarts = sum(own, "restarts");
            long ready = own.stream().filter(c -> isTrue(c.get("isReady"))).count();
            Double cpuMillicores = nanocores == null ? null : round(nanocores / 1_000_000);

            pod.put("status", capitalize(pod.get("status")));
            pod.put("ready", own.isEmpty() ? null : ready + "/" + own.size());
            pod.put("restarts", restarts == null ? null : restarts.longValue());
            pod.put("cpuMillicores", cpuMillicores);
            putCpuResources(pod, cpuMillicores, own);
            pod.put("memoryBytes", u.get("memoryBytes"));
            pod.put("startTime", u.get("startTime"));
            pod.put("age", age(u.get("startTime"), et));
        }
        return rows;
    }

    /**
     * CPU request, limit and utilisation of a pod, summed over its live containers (init and terminated ones left out).
     *
     * Basis of the percentages (Dynatrace's convention):
     *  - cpuPctOfRequest = usage / request. The headline number: it is the right-sizing / efficiency view, and the
     *    request is what the scheduler reserves on the node.
     *  - cpuPctOfLimit   = usage / limit. The throttling-risk view (CFS throttles a container at its limit).
     *    Only given when EVERY live container defines a limit; the pod usage covers all containers, so dividing it
     *    by a partial sum of limits would overstate the figure.
     *  - cpuDefaultBasis says which one the page should lead with: "request", else "limit", else null.
     * cpuLimitMillicores stays the sum of the limits that are defined (a lower bound when coverage is not full),
     * the same as the workload table; the coverage strings ("2/3") tell how many containers define the value.
     */
    private static void putCpuResources(Map<String, Object> pod, Double usageMillicores,
                                        List<Map<String, Object>> containers) {
        List<Map<String, Object>> live = containers.stream()
                .filter(c -> !"Terminated".equals(c.get("state"))).toList();
        Double requestCores = sum(live, "cpuRequestCores");
        Double limitCores = sum(live, "cpuLimitCores");
        Double requestMillicores = round(requestCores == null ? null : requestCores * 1000);
        Double limitMillicores = round(limitCores == null ? null : limitCores * 1000);
        boolean everyContainerLimited = !live.isEmpty()
                && live.stream().allMatch(c -> number(c.get("cpuLimitCores")) != null);

        pod.put("cpuRequestMillicores", requestMillicores);
        pod.put("cpuLimitMillicores", limitMillicores);
        pod.put("cpuRequestCoverage", coverage(live, "cpuRequestCores"));
        pod.put("cpuLimitCoverage", coverage(live, "cpuLimitCores"));
        pod.put("cpuPctOfRequest", percent(usageMillicores, requestMillicores));
        pod.put("cpuPctOfLimit", everyContainerLimited ? percent(usageMillicores, limitMillicores) : null);
        pod.put("cpuDefaultBasis", positive(requestMillicores) ? "request"
                : everyContainerLimited && positive(limitMillicores) ? "limit" : null);
    }

    /** "2/3" = how many containers define the value. */
    private static String coverage(List<Map<String, Object>> containers, String key) {
        if (containers.isEmpty()) return null;
        long defined = containers.stream().filter(c -> number(c.get(key)) != null).count();
        return defined + "/" + containers.size();
    }

    private static boolean positive(Double value) {
        return value != null && value > 0;
    }

    /** Volumes of the selected pod(s). Only name and size are collected. */
    public List<Map<String, Object>> getPodVolumes(Scope scope, String st, String et,
                                                   List<String> namespaces, List<String> pods) throws IOException {
        List<Map<String, Object>> rows = latestRows(client, index, scope, st, et,
                "kubernetes.volume", namespaces, pods,
                keys("namespace", "kubernetes.namespace",
                        "pod", "kubernetes.pod.name",
                        "name", "kubernetes.volume.name"),
                Map.of("usedBytes", "kubernetes.volume.fs.used.bytes",
                        "capacityBytes", "kubernetes.volume.fs.capacity.bytes"));
        rows.forEach(r -> {
            r.put("path", null);
            r.put("type", null);
            r.put("source", null);
            r.put("readOnly", null);
        });
        return rows;
    }
}