package com.apmosys.kubernetes.service.table;


import com.apmosys.kubernetes.service.WorkloadStateService;
import com.apmosys.kubernetes.util.Scope;
import com.apmosys.kubernetes.util.SnapshotCache;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;
import java.util.regex.Pattern;

import static com.apmosys.kubernetes.util.TableHelper.*;

/**
 * Workloads list (Deployment, DaemonSet, StatefulSet, standalone ReplicaSet, Job, CronJob) and the pods of one workload.
 * Status / statusReason come from WorkloadStateService, the same source as the workload cards and details,
 * so the table, the cards and the details page always show the same status.
 */
@Service
@RequiredArgsConstructor
public class WorkloadTableService {

    private final ElasticsearchClient client;
    private final SnapshotCache cache;
    private final PodTableService podTableService;
    private final ContainerTableService containerTableService;
    private final WorkloadStateService workloadStateService;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    public List<Map<String, Object>> getWorkloads(Scope scope, String st, String et,
                                                  List<String> namespaces) throws IOException {
        return cache.rows(SnapshotCache.key("workloadTable", scope, st, et, namespaces, null),
                () -> loadWorkloads(scope, st, et, namespaces));
    }

    private List<Map<String, Object>> loadWorkloads(Scope scope, String st, String et,
                                                    List<String> namespaces) throws IOException {
        List<Map<String, Object>> pods = podTableService.getPods(scope, st, et, namespaces, null);
        List<Map<String, Object>> replicaSets = replicaSets(scope, st, et, namespaces);
        List<Map<String, Object>> containers = containerTableService.getContainers(scope, st, et, namespaces, null);
        Map<String, List<Map<String, Object>>> containersByPod = containersByPod(containers);
        Map<String, List<Map<String, Object>>> containersByDaemonSet = containersByDaemonSet(containers);
        List<Map<String, Object>> states = workloadStateService.getWorkloads(scope, st, et, namespaces);
        Map<String, Map<String, Object>> stateByKey = new HashMap<>();
        for (Map<String, Object> s : states) stateByKey.put(stateKey(s.get("kind"), s), s);
        List<Map<String, Object>> rows = new ArrayList<>();

        for (Map<String, Object> d : latestRows(client, index, scope, st, et,
                "kubernetes.state_deployment", namespaces, null,
                keys("namespace", "kubernetes.namespace", "name", "kubernetes.deployment.name"),
                Map.of("desired", "kubernetes.deployment.replicas.desired",
                        "ready", "kubernetes.deployment.replicas.available",
                        "updated", "kubernetes.deployment.replicas.updated"))) {
            rows.add(withState(workload("Deployment", d, podsOf("Deployment", d, pods, replicaSets), containersByPod, containersByDaemonSet),
                    stateByKey.get(stateKey("Deployment", d))));
        }

        for (Map<String, Object> d : latestRows(client, index, scope, st, et,
                "kubernetes.state_daemonset", namespaces, null,
                keys("namespace", "kubernetes.namespace", "name", "kubernetes.daemonset.name"),
                Map.of("desired", "kubernetes.daemonset.replicas.desired",
                        "ready", "kubernetes.daemonset.replicas.ready"))) {
            rows.add(withState(workload("DaemonSet", d, podsOf("DaemonSet", d, pods, replicaSets), containersByPod, containersByDaemonSet),
                    stateByKey.get(stateKey("DaemonSet", d))));
        }

        for (Map<String, Object> r : replicaSets) {          // only ReplicaSets that no Deployment owns
            if (r.get("deployment") == null) {
                rows.add(withState(workload("ReplicaSet", r, podsOf("ReplicaSet", r, pods, replicaSets), containersByPod, containersByDaemonSet),
                        stateByKey.get(stateKey("ReplicaSet", r))));
            }
        }

        Map<String, String> owners = workloadStateService.podOwners(scope, st, et, namespaces);
        for (Map<String, Object> state : states) {
            String kind = String.valueOf(state.get("kind"));
            if (!List.of("StatefulSet", "Job", "CronJob").contains(kind)) continue;
            List<Map<String, Object>> owned = "CronJob".equals(kind) ? List.of()
                    : podsOwnedBy(kind, state, pods, owners);
            rows.add(withState(workload(kind, state, owned, containersByPod, containersByDaemonSet), state));
        }

        rows.sort(Comparator.comparing((Map<String, Object> r) -> String.valueOf(r.get("namespace")))
                .thenComparing(r -> String.valueOf(r.get("name"))));
        return rows;
    }

    /** Pods of one workload. type: Deployment (default), DaemonSet or ReplicaSet. */
    public List<Map<String, Object>> getWorkloadPods(Scope scope, String st, String et, String namespace,
                                                     String name, String type) throws IOException {
        List<String> namespaces = List.of(namespace);
        String workloadType = normalizeType(type);
        List<Map<String, Object>> pods = podTableService.getPods(scope, st, et, namespaces, null);
        Map<String, Object> workload = new HashMap<>();
        workload.put("namespace", namespace);
        workload.put("name", name);
        if ("StatefulSet".equals(workloadType) || "Job".equals(workloadType)) {
            return podsOwnedBy(workloadType, workload, pods, workloadStateService.podOwners(scope, st, et, namespaces));
        }
        List<Map<String, Object>> replicaSets = "DaemonSet".equals(workloadType)
                ? List.of() : replicaSets(scope, st, et, namespaces);
        return podsOf(workloadType, workload, pods, replicaSets);
    }

    /* ---------- helpers ---------- */

    private List<Map<String, Object>> replicaSets(Scope scope, String st, String et,
                                                  List<String> namespaces) throws IOException {
        return latestRows(client, index, scope, st, et,
                "kubernetes.state_replicaset", namespaces, null,
                keys("namespace", "kubernetes.namespace", "name", "kubernetes.replicaset.name"),
                Map.of("deployment", "kubernetes.deployment.name",
                        "desired", "kubernetes.replicaset.replicas.desired",
                        "ready", "kubernetes.replicaset.replicas.ready"));
    }

    private static String stateKey(Object kind, Map<String, Object> w) {
        return kind + "/" + w.get("namespace") + "/" + w.get("name");
    }

    /** Takes status and statusReason from WorkloadStateService so the table matches the cards and the details page. */
    private Map<String, Object> withState(Map<String, Object> row, Map<String, Object> state) {
        if (state == null) {                 // not in the state data: keep the table's own status
            row.put("statusReason", null);
            return row;
        }
        Object reason = state.get("statusReason");
        Double desired = number(state.get("desired"));
        if (reason == null && desired != null && desired == 0) reason = "Scaled to 0";
        row.put("status", state.get("status"));
        row.put("statusReason", reason);
        return row;
    }

    /** Pods of a StatefulSet or Job, by the owner map ("Kind/name" per pod). */
    private List<Map<String, Object>> podsOwnedBy(String kind, Map<String, Object> workload,
                                                  List<Map<String, Object>> pods, Map<String, String> owners) {
        String wanted = kind + "/" + workload.get("name");
        return pods.stream()
                .filter(p -> workload.get("namespace").equals(p.get("namespace"))
                        && wanted.equals(owners.get(id(p, "namespace", "name"))))
                .toList();
    }

    private List<Map<String, Object>> podsOf(String type, Map<String, Object> workload,
                                             List<Map<String, Object>> pods,
                                             List<Map<String, Object>> replicaSets) {
        Object namespace = workload.get("namespace");
        String name = String.valueOf(workload.get("name"));

        if ("Deployment".equals(type)) {
            Set<Object> owned = new HashSet<>();
            for (Map<String, Object> rs : replicaSets) {
                if (namespace.equals(rs.get("namespace")) && name.equals(rs.get("deployment"))) owned.add(rs.get("name"));
            }
            return pods.stream()
                    .filter(p -> namespace.equals(p.get("namespace")) && owned.contains(p.get("replicaSet")))
                    .toList();
        }
        if ("ReplicaSet".equals(type)) {
            return pods.stream()
                    .filter(p -> namespace.equals(p.get("namespace")) && name.equals(p.get("replicaSet")))
                    .toList();
        }
        // DaemonSet: pods carry no owner field, so match "<daemonset>-<5 chars>" among pods without a ReplicaSet
        Pattern pattern = Pattern.compile("^" + Pattern.quote(name) + "-[a-z0-9]{5}$");
        return pods.stream()
                .filter(p -> namespace.equals(p.get("namespace")) && p.get("replicaSet") == null
                        && pattern.matcher(String.valueOf(p.get("name"))).matches())
                .toList();
    }

    private Map<String, Object> workload(String type, Map<String, Object> w, List<Map<String, Object>> pods,
                                         Map<String, List<Map<String, Object>>> containersByPod,
                                         Map<String, List<Map<String, Object>>> containersByDaemonSet) {
        Double desired = number(w.get("desired"));
        Double ready = number(w.get("ready"));
        Double updated = number(w.get("updated"));
        Double restarts = sum(pods, "restarts");

        Map<String, Object> row = new LinkedHashMap<>();
        row.put("namespace", w.get("namespace"));
        row.put("name", w.get("name"));
        row.put("type", type);
        row.put("desired", desired);
        row.put("ready", ready);
        row.put("readyText", desired == null || ready == null ? null : ready.longValue() + "/" + desired.longValue());
        row.put("status", status(desired, ready));
        row.put("updating", desired == null || updated == null ? null : updated < desired);
        row.put("pods", pods.size());
        row.put("cpuMillicores", round(sum(pods, "cpuMillicores")));
        row.put("memoryBytes", sum(pods, "memoryBytes"));

        // Requests and limits = sum over the workload's live containers (state_container values).
        // DaemonSet: containers carry kubernetes.daemonset.name, so they are matched directly by that field.
        // Deployment / ReplicaSet: no owner field is used, the containers come from the workload's pods
        // (ReplicaSet -> Deployment). Terminated containers and init containers do not count.
        List<Map<String, Object>> owned = "DaemonSet".equals(type)
                ? containersByDaemonSet.getOrDefault(id(w, "namespace", "name"), List.of())
                : List.of();
        List<Map<String, Object>> live = new ArrayList<>();
        if (!owned.isEmpty()) {
            for (Map<String, Object> c : owned) {
                if (!"Terminated".equals(c.get("state"))) live.add(c);
            }
        } else {
            for (Map<String, Object> pod : pods) {
                for (Map<String, Object> c : containersByPod.getOrDefault(id(pod, "namespace", "name"), List.of())) {
                    if (!"Terminated".equals(c.get("state"))) live.add(c);
                }
            }
        }
        // Limits are the sum of the limits that are defined; a container without a limit adds nothing, and the
        // coverage columns below ("2/3") show how many containers define one. (Before: any container without a
        // limit made the whole workload limit null.)
        Double cpuRequestCores = sum(live, "cpuRequestCores");
        Double cpuLimitCores = sum(live, "cpuLimitCores");
        row.put("cpuRequestMillicores", round(cpuRequestCores == null ? null : cpuRequestCores * 1000));
        row.put("cpuLimitMillicores", round(cpuLimitCores == null ? null : cpuLimitCores * 1000));
        row.put("memoryRequestBytes", sum(live, "memoryRequestBytes"));
        row.put("memoryLimitBytes", sum(live, "memoryLimitBytes"));
        row.put("cpuLimitCoverage", coverage(live, "cpuLimitCores"));        // "2/3" = containers that define a limit
        row.put("memoryLimitCoverage", coverage(live, "memoryLimitBytes"));

        row.put("restarts", restarts == null ? null : restarts.longValue());
        row.put("age", null);       // creation time of the workload is not collected
        row.put("version", version(String.valueOf(w.get("name")), pods, containersByPod));
        return row;
    }

    private String coverage(List<Map<String, Object>> containers, String key) {
        if (containers.isEmpty()) return null;
        long defined = containers.stream().filter(c -> number(c.get(key)) != null).count();
        return defined + "/" + containers.size();
    }

    /** Containers keyed by id(namespace, pod); init containers left out. */
    private Map<String, List<Map<String, Object>>> containersByPod(List<Map<String, Object>> containers) {
        Map<String, List<Map<String, Object>>> map = new HashMap<>();
        for (Map<String, Object> c : containers) {
            if (!"init".equals(c.get("type"))) {
                map.computeIfAbsent(id(c, "namespace", "pod"), k -> new ArrayList<>()).add(c);
            }
        }
        return map;
    }

    /** Containers keyed by id(namespace, daemonset), from kubernetes.daemonset.name; init containers left out. */
    private Map<String, List<Map<String, Object>>> containersByDaemonSet(List<Map<String, Object>> containers) {
        Map<String, List<Map<String, Object>>> map = new HashMap<>();
        for (Map<String, Object> c : containers) {
            if (!"init".equals(c.get("type")) && c.get("daemonset") != null) {
                map.computeIfAbsent(id(c, "namespace", "daemonset"), k -> new ArrayList<>()).add(c);
            }
        }
        return map;
    }

    /** Version of a workload = image tag of its main container (the one named like the workload, else the first). */
    private String version(String workloadName, List<Map<String, Object>> pods,
                           Map<String, List<Map<String, Object>>> containersByPod) {
        String first = null;
        for (Map<String, Object> pod : pods) {
            for (Map<String, Object> c : containersByPod.getOrDefault(id(pod, "namespace", "name"), List.of())) {
                String tag = imageTag(c.get("image"));
                if (tag == null) continue;
                if (workloadName.equals(c.get("name"))) return tag;
                if (first == null) first = tag;
            }
        }
        return first;
    }

    /** repo/app:1.2.3 -> 1.2.3, repo/app -> latest, repo/app@sha256:abc... -> sha256:<12 chars> */
    private String imageTag(Object image) {
        if (image == null) return null;
        String s = image.toString();
        int at = s.indexOf('@');
        if (at >= 0) return s.substring(at + 1, Math.min(s.length(), at + 1 + "sha256:".length() + 12));
        int colon = s.indexOf(':', s.lastIndexOf('/') + 1);
        return colon < 0 ? "latest" : s.substring(colon + 1);
    }

    private String status(Double desired, Double ready) {
        if (desired == null || ready == null) return null;
        if (desired == 0) return "Scaled to 0";
        return ready.equals(desired) ? "Running" : "Degraded";
    }

    private String normalizeType(String type) {
        if (type == null) return "Deployment";
        return switch (type.toLowerCase()) {
            case "daemonset" -> "DaemonSet";
            case "replicaset" -> "ReplicaSet";
            case "statefulset" -> "StatefulSet";
            case "job" -> "Job";
            default -> "Deployment";
        };
    }
}