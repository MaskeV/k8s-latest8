package com.apmosys.kubernetes.service.table;

import com.apmosys.kubernetes.service.WorkloadStateService;
import com.apmosys.kubernetes.util.Scope;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;

import static com.apmosys.kubernetes.util.TableHelper.*;

/**
 * Cluster overview rankings, calculated from the pod and container tables:
 *  - top workloads by CPU and by memory (a workload = the owner of its pods, e.g. a Deployment)
 *  - top namespaces by pods, CPU, memory and restarts
 *
 * Request and limit of a workload = sum over the containers of its pods (state_container), the same
 * way a Kibana lens would group by workload and sum cpu.request.cores / cpu.limit.cores.
 */
@Service
@RequiredArgsConstructor
public class TopTableService {

    private static final int TOP = 5;

    private final PodTableService podTableService;
    private final ContainerTableService containerTableService;
    private final WorkloadStateService workloadStateService;

    /* ============================================ top workloads ============================================ */

    /** { cpu: [...], memory: [...] }. pctOfTotal = share of the cluster's total usage. */
    public Map<String, Object> getTopWorkloads(Scope scope, String st, String et) throws IOException {
        List<Map<String, Object>> pods = podTableService.getPods(scope, st, et, null, null);
        List<Map<String, Object>> workloads = workloads(scope, st, et, pods);

        Double totalCpu = sum(pods, "cpuMillicores");
        Double totalMemory = sum(pods, "memoryBytes");

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("cpu", top(workloads, "cpuMillicores", totalCpu, "usageCores", 1000,
                "cpuRequestCores", "cpuLimitCores", "requestCores", "limitCores"));
        result.put("memory", top(workloads, "memoryBytes", totalMemory, "usageBytes", 1,
                "memoryRequestBytes", "memoryLimitBytes", "requestBytes", "limitBytes"));
        return result;
    }

    /** One row per workload: kind, name, namespace, pods, usage, requests and limits. */
    private List<Map<String, Object>> workloads(Scope scope, String st, String et,
                                                List<Map<String, Object>> pods) throws IOException {
        Map<String, String> owners = workloadStateService.podOwners(scope, st, et, null);

        Map<String, List<Map<String, Object>>> containersByPod = new HashMap<>();
        for (Map<String, Object> c : containerTableService.getContainers(scope, st, et, null, null)) {
            if ("init".equals(c.get("type")) || "Terminated".equals(c.get("state"))) continue;
            containersByPod.computeIfAbsent(id(c, "namespace", "pod"), k -> new ArrayList<>()).add(c);
        }

        // group the pods by workload; a pod without an owner is its own workload
        Map<String, List<Map<String, Object>>> groups = new LinkedHashMap<>();
        for (Map<String, Object> pod : pods) {
            String owner = owners.get(id(pod, "namespace", "name"));
            String workload = owner != null ? owner : "Pod/" + pod.get("name");
            groups.computeIfAbsent(pod.get("namespace") + "|" + workload, k -> new ArrayList<>()).add(pod);
        }

        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map.Entry<String, List<Map<String, Object>>> group : groups.entrySet()) {
            List<Map<String, Object>> own = group.getValue();
            List<Map<String, Object>> containers = new ArrayList<>();
            own.forEach(p -> containers.addAll(containersByPod.getOrDefault(id(p, "namespace", "name"), List.of())));

            String workload = group.getKey().substring(group.getKey().indexOf('|') + 1);   // "Deployment/cart"
            int slash = workload.indexOf('/');

            Map<String, Object> row = new LinkedHashMap<>();
            row.put("kind", workload.substring(0, slash));
            row.put("name", workload.substring(slash + 1));
            row.put("namespace", own.get(0).get("namespace"));
            row.put("pods", own.size());
            row.put("cpuMillicores", sum(own, "cpuMillicores"));
            row.put("memoryBytes", sum(own, "memoryBytes"));
            row.put("cpuRequestCores", sum(containers, "cpuRequestCores"));
            row.put("cpuLimitCores", sum(containers, "cpuLimitCores"));
            row.put("memoryRequestBytes", sum(containers, "memoryRequestBytes"));
            row.put("memoryLimitBytes", sum(containers, "memoryLimitBytes"));
            rows.add(row);
        }
        return rows;
    }

    private List<Map<String, Object>> top(List<Map<String, Object>> workloads, String usageKey, Double total,
                                          String usageName, double divisor, String requestKey, String limitKey,
                                          String requestName, String limitName) {
        return workloads.stream()
                .filter(w -> number(w.get(usageKey)) != null && number(w.get(usageKey)) > 0)
                .sorted((a, b) -> Double.compare(number(b.get(usageKey)), number(a.get(usageKey))))
                .limit(TOP)
                .map(w -> {
                    Double usage = number(w.get(usageKey));
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("name", w.get("name"));
                    row.put("kind", w.get("kind"));
                    row.put("namespace", w.get("namespace"));
                    row.put(usageName, round(usage / divisor));
                    row.put("pctOfTotal", percent(usage, total));
                    row.put(requestName, w.get(requestKey));
                    row.put(limitName, w.get(limitKey));   // null when no container of the workload sets a limit
                    return row;
                }).toList();
    }

    /* ========================================== top namespaces ============================================ */


    public Map<String, Object> getTopNamespaces(Scope scope, String st, String et) throws IOException {
        List<Map<String, Object>> pods = podTableService.getPods(scope, st, et, null, null);

        Map<String, List<Map<String, Object>>> byNamespace = new TreeMap<>();
        for (Map<String, Object> pod : pods) {
            byNamespace.computeIfAbsent(String.valueOf(pod.get("namespace")), k -> new ArrayList<>()).add(pod);
        }

        List<Map<String, Object>> rows = new ArrayList<>();
        byNamespace.forEach((name, own) -> {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("name", name);
            row.put("pods", own.size());
            row.put("cpuMillicores", sum(own, "cpuMillicores"));
            row.put("memoryBytes", sum(own, "memoryBytes"));
            row.put("restarts", sum(own, "restarts"));
            rows.add(row);
        });

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("pods", ranking(rows, "pods"));
        result.put("cpu", ranking(rows, "cpuMillicores"));
        result.put("memory", ranking(rows, "memoryBytes"));
        result.put("restarts", ranking(rows, "restarts"));
        return result;
    }

    private Map<String, Object> ranking(List<Map<String, Object>> namespaces, String key) {
        Double total = sum(namespaces, key);
        List<Map<String, Object>> rows = namespaces.stream()
                .filter(n -> number(n.get(key)) != null && number(n.get(key)) > 0)
                .sorted((a, b) -> Double.compare(number(b.get(key)), number(a.get(key))))
                .limit(TOP)
                .map(n -> {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("name", n.get("name"));
                    row.put("value", n.get(key) instanceof Double d ? round(d) : n.get(key));
                    row.put("pct", percent(number(n.get(key)), total));
                    return row;
                }).toList();

        Map<String, Object> block = new LinkedHashMap<>();
        block.put("total", total);
        block.put("rows", rows);
        return block;
    }
}