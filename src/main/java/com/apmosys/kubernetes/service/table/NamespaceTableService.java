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
public class NamespaceTableService {

    private final ElasticsearchClient client;
    private final SnapshotCache cache;
    private final PodTableService podTableService;
    private final NodeTableService nodeTableService;
    private final ServiceTableService serviceTableService;
    private final PvcTableService pvcTableService;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    public List<Map<String, Object>> getNamespaces(Scope scope, String st, String et,
                                                   List<String> namespaces) throws IOException {
        return cache.rows(SnapshotCache.key("namespaceTable", scope, st, et, namespaces, null),
                () -> loadNamespaces(scope, st, et, namespaces));
    }

    private List<Map<String, Object>> loadNamespaces(Scope scope, String st, String et,
                                                     List<String> namespaces) throws IOException {

        List<Map<String, Object>> list = latestRows(client, index, scope, st, et,
                "kubernetes.state_namespace", namespaces, null,
                keys("name", "kubernetes.namespace"),
                Map.of("active", "kubernetes.state_namespace.status.active"));

        Map<String, List<Map<String, Object>>> pods = byNamespace(
                podTableService.getPods(scope, st, et, namespaces, null));
        Map<String, List<Map<String, Object>>> services = byNamespace(
                serviceTableService.getServices(scope, st, et, namespaces));
        Map<String, List<Map<String, Object>>> pvcs = byNamespace(
                pvcTableService.getPvcs(scope, st, et, namespaces));
        Map<String, List<Map<String, Object>>> deployments = byNamespace(latestRows(client, index, scope, st, et,
                "kubernetes.state_deployment", namespaces, null,
                keys("namespace", "kubernetes.namespace", "name", "kubernetes.deployment.name"),
                Map.of()));

        // state_namespace only reports some namespaces, so add every namespace that has pods, services,
        // deployments or PVCs (their "active" state is then unknown)
        Set<String> known = new HashSet<>();
        list.forEach(n -> known.add((String) n.get("name")));
        Set<String> found = new TreeSet<>();
        found.addAll(pods.keySet());
        found.addAll(services.keySet());
        found.addAll(pvcs.keySet());
        found.addAll(deployments.keySet());
        for (String name : found) {
            if (name != null && known.add(name)) {
                Map<String, Object> n = new LinkedHashMap<>();
                n.put("name", name);
                n.put("active", null);
                list.add(n);
            }
        }
        list.sort(Comparator.comparing(n -> String.valueOf(n.get("name"))));

        Map<String, Long> oomKills = oomKills(scope, st, et, namespaces);

        // CPU / memory % = namespace usage / node allocatable
        List<Map<String, Object>> nodes = nodeTableService.nodeStates(scope, st, et);
        Double cpuAllocatable = sum(nodes, "cpuAllocatable");
        Double memoryAllocatable = sum(nodes, "memoryAllocatable");

        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map<String, Object> ns : list) {
            String name = (String) ns.get("name");
            List<Map<String, Object>> own = pods.getOrDefault(name, List.of());

            long running = own.stream().filter(p -> "Running".equals(p.get("status"))).count();
            long unhealthy = own.stream().filter(this::isUnhealthy).count();
            Double millicores = sum(own, "cpuMillicores");
            Double memory = sum(own, "memoryBytes");
            Double restarts = sum(own, "restarts");

            Map<String, Object> row = new LinkedHashMap<>();
            row.put("name", name);
            row.put("cluster", null);   // the controller fills in the cluster name
            row.put("status", unhealthy == 0 && !"false".equalsIgnoreCase(String.valueOf(ns.get("active"))) ? "Healthy" : "Warning");
            row.put("podsUsed", running);
            row.put("podsTotal", own.size());
            row.put("deployments", deployments.getOrDefault(name, List.of()).size());
            row.put("services", services.getOrDefault(name, List.of()).size());
            row.put("cpu", percent(millicores == null ? null : millicores / 1000, cpuAllocatable));
            row.put("memory", percent(memory, memoryAllocatable));
            row.put("cpuMillicores", round(millicores));
            row.put("memoryBytes", memory);
            row.put("storage", null);   // used % of storage is not collected
            row.put("storageRequestedBytes", sum(pvcs.getOrDefault(name, List.of()), "requestedBytes"));
            row.put("restarts", metric(restarts == null ? 0L : restarts.longValue()));
            row.put("unhealthyPods", metric(unhealthy));
            row.put("cpuThrottling", metric(null));
            row.put("oomKills", metric(oomKills.getOrDefault(name, 0L)));
            row.put("alerts", null);
            row.put("alertLevel", null);
            rows.add(row);
        }
        return rows;
    }

    /** Containers per namespace whose last termination was OOMKilled. */
    private Map<String, Long> oomKills(Scope scope, String st, String et, List<String> namespaces) throws IOException {
        Map<String, Long> counts = new HashMap<>();
        for (Map<String, Object> c : latestRows(client, index, scope, st, et, "kubernetes.state_container",
                namespaces, null,
                keys("namespace", "kubernetes.namespace", "pod", "kubernetes.pod.name",
                        "name", "kubernetes.container.name"),
                Map.of("reason", "kubernetes.container.status.last_terminated_reason"))) {
            if ("OOMKilled".equals(c.get("reason"))) counts.merge((String) c.get("namespace"), 1L, Long::sum);
        }
        return counts;
    }

    private boolean isUnhealthy(Map<String, Object> pod) {
        if ("Succeeded".equals(pod.get("status"))) return false;
        if (!"Running".equals(pod.get("status"))) return true;
        String ready = (String) pod.get("ready");   // "1/2"
        if (ready == null) return false;
        String[] parts = ready.split("/");
        return !parts[0].equals(parts[1]);
    }

    private Map<String, List<Map<String, Object>>> byNamespace(List<Map<String, Object>> rows) {
        Map<String, List<Map<String, Object>>> map = new HashMap<>();
        rows.forEach(r -> map.computeIfAbsent((String) r.get("namespace"), k -> new ArrayList<>()).add(r));
        return map;
    }

    /** Shape used by the frontend: { value, sev }. Severity is left empty. */
    private Map<String, Object> metric(Object value) {
        Map<String, Object> metric = new LinkedHashMap<>();
        metric.put("value", value);
        metric.put("sev", "");
        return metric;
    }
}