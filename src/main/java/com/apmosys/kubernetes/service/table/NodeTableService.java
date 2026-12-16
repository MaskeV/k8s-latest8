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
public class NodeTableService {

    private final ElasticsearchClient client;
    private final PodTableService podTableService;
    private final ContainerTableService containerTableService;
    private final SnapshotCache cache;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    private static final String ROLE_LABEL = "kubernetes.labels.node-role_kubernetes_io/";

    public List<Map<String, Object>> getNodes(Scope scope, String st, String et) throws IOException {
        return cache.rows(SnapshotCache.key("nodeTable", scope, st, et, null, null),
                () -> loadNodes(scope, st, et));
    }

    private List<Map<String, Object>> loadNodes(Scope scope, String st, String et) throws IOException {
        List<Map<String, Object>> states = nodeStates(scope, st, et);

        Map<String, Map<String, Object>> usage = indexBy(latestRows(client, index, scope, st, et,
                "kubernetes.node", null, null,
                keys("name", "kubernetes.node.name"),
                Map.of("cpuNanocores", "kubernetes.node.cpu.usage.nanocores",
                        "memoryBytes", "kubernetes.node.memory.workingset.bytes")), "name");

        // Pods and containers are read ONCE for the whole scope and grouped by node.
        // Before, every node ran its own pod + container queries (about 6 queries per node).
        List<Map<String, Object>> allPods = podTableService.getPods(scope, st, et, null, null);
        Map<String, String> nodeOfPod = new HashMap<>();
        Map<String, Long> activePods = new HashMap<>();
        for (Map<String, Object> p : allPods) {
            String node = (String) p.get("node");
            nodeOfPod.put(id(p, "namespace", "name"), node);
            if (node != null && !"Succeeded".equals(p.get("status")) && !"Failed".equals(p.get("status"))) {
                activePods.merge(node, 1L, Long::sum);
            }
        }
        Map<String, List<Map<String, Object>>> runningByNode = new HashMap<>();
        for (Map<String, Object> c : containerTableService.getContainers(scope, st, et, null, null)) {
            if (!"Running".equals(c.get("state"))) continue;
            String node = nodeOfPod.get(id(c, "namespace", "pod"));
            if (node != null) runningByNode.computeIfAbsent(node, k -> new ArrayList<>()).add(c);
        }

        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map<String, Object> s : states) {
            String name = (String) s.get("name");
            Map<String, Object> u = usage.getOrDefault(id(s, "name"), Map.of());
            Double cpuAllocatable = number(s.get("cpuAllocatable"));
            Double memoryAllocatable = number(s.get("memoryAllocatable"));
            Double nanocores = number(u.get("cpuNanocores"));

            long podsUsed = activePods.getOrDefault(name, 0L);
            List<Map<String, Object>> running = runningByNode.getOrDefault(name, List.of());

            String condition = condition(s);
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("name", name);
            row.put("status", status(s, condition));
            row.put("condition", condition);
            row.put("role", role(s));
            row.put("version", s.get("version"));
            row.put("podsUsed", podsUsed);
            row.put("podsTotal", s.get("podsAllocatable"));
            row.put("cpuUsage", percent(nanocores == null ? null : nanocores / 1e9, cpuAllocatable));
            row.put("memoryUsage", percent(number(u.get("memoryBytes")), memoryAllocatable));
            row.put("cpuRequests", percent(sum(running, "cpuRequestCores"), cpuAllocatable));
            row.put("memoryRequests", percent(sum(running, "memoryRequestBytes"), memoryAllocatable));
            row.put("cpuAllocatableCores", cpuAllocatable);
            row.put("memoryAllocatableBytes", s.get("memoryAllocatable"));
            rows.add(row);
        }
        return rows;
    }

    /** Condition table on the node details page. */
    public List<Map<String, Object>> getConditions(Scope scope, String st, String et) throws IOException {
        List<Map<String, Object>> result = new ArrayList<>();
        for (Map<String, Object> s : nodeStates(scope, st, et)) {
            result.add(conditionRow("Ready", s.get("ready")));
            result.add(conditionRow("MemoryPressure", s.get("memoryPressure")));
            result.add(conditionRow("DiskPressure", s.get("diskPressure")));
            result.add(conditionRow("PIDPressure", s.get("pidPressure")));
            result.add(conditionRow("NetworkUnavailable", null));
        }
        return result;
    }

    /** Raw kube-state-metrics data of the node. Also used by the namespace table. */
    public List<Map<String, Object>> nodeStates(Scope scope, String st, String et) throws IOException {
        return cache.rows(SnapshotCache.key("nodeStates", scope, st, et, null, null),
                () -> loadNodeStates(scope, st, et));
    }

    private List<Map<String, Object>> loadNodeStates(Scope scope, String st, String et) throws IOException {
        return latestRows(client, index, scope, st, et,
                "kubernetes.state_node", null, null,
                keys("name", "kubernetes.node.name"),
                Map.ofEntries(
                        Map.entry("ready", "kubernetes.node.status.ready"),
                        Map.entry("memoryPressure", "kubernetes.node.status.memory_pressure"),
                        Map.entry("diskPressure", "kubernetes.node.status.disk_pressure"),
                        Map.entry("pidPressure", "kubernetes.node.status.pid_pressure"),
                        Map.entry("version", "kubernetes.node.kubelet.version"),
                        Map.entry("cpuAllocatable", "kubernetes.node.cpu.allocatable.cores"),
                        Map.entry("memoryAllocatable", "kubernetes.node.memory.allocatable.bytes"),
                        Map.entry("podsAllocatable", "kubernetes.node.pod.allocatable.total"),
                        Map.entry("master", ROLE_LABEL + "master"),
                        Map.entry("controlPlane", ROLE_LABEL + "control-plane"),
                        Map.entry("worker", ROLE_LABEL + "worker")));
    }

    private Map<String, Object> conditionRow(String name, Object value) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("name", name);
        row.put("status", value == null ? null : capitalize(value));
        row.put("since", null);   // last transition time is not collected
        return row;
    }

    /** Ready condition unknown (null) is "Unknown", the same word the node health donut uses. */
    private String status(Map<String, Object> s, String condition) {
        if (s.get("ready") == null) return "Unknown";
        if (!isTrue(s.get("ready"))) return "NotReady";
        return condition.equals("Ready") ? "Ready" : "Warning";
    }

    private String condition(Map<String, Object> s) {
        if (s.get("ready") == null) return "Unknown";
        if (!isTrue(s.get("ready"))) return "NotReady";
        if (isTrue(s.get("memoryPressure"))) return "MemoryPressure";
        if (isTrue(s.get("diskPressure"))) return "DiskPressure";
        if (isTrue(s.get("pidPressure"))) return "PIDPressure";
        return "Ready";
    }

    /** control-plane / master / worker, from the node labels. Also used by the node details. */
    public static String role(Map<String, Object> s) {
        List<String> roles = new ArrayList<>();
        if (s.get("controlPlane") != null) roles.add("control-plane");
        if (s.get("master") != null) roles.add("master");
        if (s.get("worker") != null) roles.add("worker");
        return roles.isEmpty() ? null : String.join(",", roles);
    }
}