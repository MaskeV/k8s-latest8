package com.apmosys.kubernetes.service;

import com.apmosys.kubernetes.util.Scope;
import com.apmosys.kubernetes.util.SnapshotCache;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;
import java.util.regex.Pattern;

import static com.apmosys.kubernetes.util.TableHelper.*;

/**
 * Current state of every workload (Deployment, DaemonSet, StatefulSet, ReplicaSet, Job, CronJob).
 * Used by the count APIs now, and meant to be reused by the workload table later.
 *
 * One row per workload:
 *   kind, namespace, name, desired, ready, status (Healthy | Degraded | Updating | Completed), statusReason
 *
 * Kinds whose dataset is not collected (StatefulSet, Job, CronJob in your sample) return no rows.
 */
@Service
@RequiredArgsConstructor
public class WorkloadStateService {

    private final ElasticsearchClient client;
    private final SnapshotCache cache;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    public static final List<String> KINDS =
            List.of("Deployment", "StatefulSet", "DaemonSet", "Job", "CronJob", "ReplicaSet");

    /** Only the requested kind (one query instead of six). A null kind returns every kind. */
    public List<Map<String, Object>> getByKind(Scope scope, String st, String et, List<String> namespaces,
                                               String kind) throws IOException {
        if (kind == null) return getWorkloads(scope, st, et, namespaces);
        String k = kind.toLowerCase();
        return cache.rows(SnapshotCache.key("workload:" + k, scope, st, et, namespaces, null), () -> switch (k) {
            case "deployment" -> deployments(scope, st, et, namespaces);
            case "daemonset" -> daemonSets(scope, st, et, namespaces);
            case "statefulset" -> statefulSets(scope, st, et, namespaces);
            case "replicaset" -> replicaSets(scope, st, et, namespaces);
            case "job" -> jobs(scope, st, et, namespaces);
            case "cronjob" -> cronJobs(scope, st, et, namespaces);
            default -> new ArrayList<>();
        });
    }

    public List<Map<String, Object>> getWorkloads(Scope scope, String st, String et,
                                                  List<String> namespaces) throws IOException {
        return cache.rows(SnapshotCache.key("workloads", scope, st, et, namespaces, null),
                () -> loadWorkloads(scope, st, et, namespaces));
    }

    private List<Map<String, Object>> loadWorkloads(Scope scope, String st, String et,
                                                    List<String> namespaces) throws IOException {
        List<Map<String, Object>> rows = new ArrayList<>();
        rows.addAll(deployments(scope, st, et, namespaces));
        rows.addAll(daemonSets(scope, st, et, namespaces));
        rows.addAll(statefulSets(scope, st, et, namespaces));
        rows.addAll(replicaSets(scope, st, et, namespaces));
        rows.addAll(jobs(scope, st, et, namespaces));
        rows.addAll(cronJobs(scope, st, et, namespaces));
        return rows;
    }

    /**
     * Owner of every pod, as "Kind/name", keyed by id(namespace, pod).
     * A pod owned by a ReplicaSet that belongs to a Deployment is reported as the Deployment.
     */
    public Map<String, String> podOwners(Scope scope, String st, String et,
                                         List<String> namespaces) throws IOException {
        return cache.map(SnapshotCache.key("podOwners", scope, st, et, namespaces, null),
                () -> loadPodOwners(scope, st, et, namespaces));
    }

    private Map<String, String> loadPodOwners(Scope scope, String st, String et,
                                              List<String> namespaces) throws IOException {
        List<Map<String, Object>> pods = latestRows(client, index, scope, st, et,
                "kubernetes.state_pod", namespaces, null,
                keys("namespace", "kubernetes.namespace", "name", "kubernetes.pod.name"),
                Map.of("replicaSet", "kubernetes.replicaset.name",
                        "deployment", "kubernetes.deployment.name",
                        "daemonSet", "kubernetes.daemonset.name",
                        "statefulSet", "kubernetes.statefulset.name",
                        "job", "kubernetes.job.name"));

        Map<String, String> rsToDeployment = new HashMap<>();
        for (Map<String, Object> rs : replicaSetRows(scope, st, et, namespaces)) {
            if (rs.get("deployment") != null) {
                rsToDeployment.put(id(rs, "namespace", "name"), (String) rs.get("deployment"));
            }
        }

        Map<String, String> owners = new HashMap<>();
        for (Map<String, Object> p : pods) {
            String ns = (String) p.get("namespace");
            String owner = null;
            if (p.get("deployment") != null) owner = "Deployment/" + p.get("deployment");
            else if (p.get("replicaSet") != null) {
                String dep = rsToDeployment.get(ns + "/" + p.get("replicaSet") + "/");
                owner = dep != null ? "Deployment/" + dep : "ReplicaSet/" + p.get("replicaSet");
            } else if (p.get("daemonSet") != null) owner = "DaemonSet/" + p.get("daemonSet");
            else if (p.get("statefulSet") != null) owner = "StatefulSet/" + p.get("statefulSet");
            else if (p.get("job") != null) owner = "Job/" + p.get("job");
            if (owner != null) owners.put(id(p, "namespace", "name"), owner);
        }

        // Pods carry no DaemonSet owner field, so match "<daemonset>-<5 chars>" among pods that have no owner yet.
        // Same rule as the workload table, so the workload cards and the workload pods list agree.
        List<Map<String, Object>> daemonSets = safeRows(scope, st, et, "kubernetes.state_daemonset", namespaces,
                "kubernetes.daemonset.name", Map.of("desired", "kubernetes.daemonset.replicas.desired"));
        if (!daemonSets.isEmpty()) {
            for (Map<String, Object> p : pods) {
                String key = id(p, "namespace", "name");
                if (owners.containsKey(key)) continue;
                for (Map<String, Object> ds : daemonSets) {
                    if (Objects.equals(ds.get("namespace"), p.get("namespace"))
                            && Pattern.matches(Pattern.quote(String.valueOf(ds.get("name"))) + "-[a-z0-9]{5}",
                            String.valueOf(p.get("name")))) {
                        owners.put(key, "DaemonSet/" + ds.get("name"));
                        break;
                    }
                }
            }
        }
        return owners;
    }

    /* ---------------------------------------------------------------- per kind */

    private List<Map<String, Object>> deployments(Scope scope, String st, String et, List<String> ns) throws IOException {
        List<Map<String, Object>> rows = safeRows(scope, st, et, "kubernetes.state_deployment", ns,
                "kubernetes.deployment.name",
                Map.of("desired", "kubernetes.deployment.replicas.desired",
                        "available", "kubernetes.deployment.replicas.available",
                        "unavailable", "kubernetes.deployment.replicas.unavailable",
                        "updated", "kubernetes.deployment.replicas.updated",
                        "paused", "kubernetes.deployment.paused"));
        for (Map<String, Object> r : rows) {
            long desired = num(r.get("desired"));
            long available = num(r.get("available"));
            long updated = num(r.get("updated"));
            String status = "Healthy", reason = null;
            if (available < desired) {
                status = updated < desired ? "Updating" : "Degraded";
                reason = available + " of " + desired + " replicas available";
            } else if (updated < desired) {
                status = "Updating";
                reason = updated + " of " + desired + " replicas updated";
            }
            finish(r, "Deployment", desired, available, status, reason);
        }
        return rows;
    }

    private List<Map<String, Object>> daemonSets(Scope scope, String st, String et, List<String> ns) throws IOException {
        List<Map<String, Object>> rows = safeRows(scope, st, et, "kubernetes.state_daemonset", ns,
                "kubernetes.daemonset.name",
                Map.of("desired", "kubernetes.daemonset.replicas.desired",
                        "ready", "kubernetes.daemonset.replicas.ready",
                        "unavailable", "kubernetes.daemonset.replicas.unavailable"));
        for (Map<String, Object> r : rows) {
            long desired = num(r.get("desired"));
            long ready = num(r.get("ready"));
            boolean degraded = ready < desired || num(r.get("unavailable")) > 0;
            finish(r, "DaemonSet", desired, ready, degraded ? "Degraded" : "Healthy",
                    degraded ? ready + " of " + desired + " pods ready" : null);
        }
        return rows;
    }

    private List<Map<String, Object>> statefulSets(Scope scope, String st, String et, List<String> ns) throws IOException {
        List<Map<String, Object>> rows = safeRows(scope, st, et, "kubernetes.state_statefulset", ns,
                "kubernetes.statefulset.name",
                Map.of("desired", "kubernetes.statefulset.replicas.desired",
                        "ready", "kubernetes.statefulset.replicas.ready",
                        "generationObserved", "kubernetes.statefulset.generation.observed",
                        "generationDesired", "kubernetes.statefulset.generation.desired"));
        for (Map<String, Object> r : rows) {
            long desired = num(r.get("desired"));
            long ready = num(r.get("ready"));
            boolean updating = num(r.get("generationObserved")) < num(r.get("generationDesired"));
            String status = updating ? "Updating" : ready < desired ? "Degraded" : "Healthy";
            finish(r, "StatefulSet", desired, ready, status,
                    "Healthy".equals(status) ? null : ready + " of " + desired + " replicas ready");
        }
        return rows;
    }

    /** Only ReplicaSets that should be running pods (desired > 0). Old revisions scaled to 0 are left out. */
    private List<Map<String, Object>> replicaSets(Scope scope, String st, String et, List<String> ns) throws IOException {
        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map<String, Object> r : replicaSetRows(scope, st, et, ns)) {
            long desired = num(r.get("desired"));
            // a ReplicaSet owned by a Deployment is part of that Deployment, not a workload of its own
            // (the workloads table skips it too; counting it here made every Deployment count twice)
            if (r.get("deployment") != null) continue;
            long ready = num(r.get("ready"));
            finish(r, "ReplicaSet", desired, ready, ready < desired ? "Degraded" : "Healthy",
                    ready < desired ? ready + " of " + desired + " replicas ready" : null);
            rows.add(r);
        }
        return rows;
    }

    private List<Map<String, Object>> replicaSetRows(Scope scope, String st, String et, List<String> ns) throws IOException {
        return safeRows(scope, st, et, "kubernetes.state_replicaset", ns,
                "kubernetes.replicaset.name",
                Map.of("desired", "kubernetes.replicaset.replicas.desired",
                        "ready", "kubernetes.replicaset.replicas.ready",
                        "deployment", "kubernetes.deployment.name"));
    }

    private List<Map<String, Object>> jobs(Scope scope, String st, String et, List<String> ns) throws IOException {
        List<Map<String, Object>> rows = safeRows(scope, st, et, "kubernetes.state_job", ns,
                "kubernetes.job.name",
                Map.of("active", "kubernetes.job.pods.active",
                        "succeeded", "kubernetes.job.pods.succeeded",
                        "failed", "kubernetes.job.pods.failed",
                        "completions", "kubernetes.job.completions.desired",
                        "complete", "kubernetes.job.status.complete",
                        "jobFailed", "kubernetes.job.status.failed"));
        for (Map<String, Object> r : rows) {
            String status = isTrue(r.get("complete")) ? "Completed"
                    : isTrue(r.get("jobFailed")) ? "Degraded" : "Healthy";
            finish(r, "Job", num(r.get("completions")), num(r.get("succeeded")), status,
                    "Degraded".equals(status) ? num(r.get("failed")) + " pod(s) failed" : null);
        }
        return rows;
    }

    private List<Map<String, Object>> cronJobs(Scope scope, String st, String et, List<String> ns) throws IOException {
        List<Map<String, Object>> rows = safeRows(scope, st, et, "kubernetes.state_cronjob", ns,
                "kubernetes.cronjob.name",
                Map.of("active", "kubernetes.cronjob.active.count",
                        "suspended", "kubernetes.cronjob.is_suspended"));
        for (Map<String, Object> r : rows) {
            // A CronJob has no replicas; its runs show up as Jobs.
            finish(r, "CronJob", null, null, "Healthy", isTrue(r.get("suspended")) ? "Suspended" : null);
        }
        return rows;
    }

    /* ---------------------------------------------------------------- helpers */

    /**
     * latestRows keyed by namespace + name. Returns an empty list instead of failing when the dataset
     * is not collected and Elasticsearch rejects one of its (unmapped) fields.
     */
    private List<Map<String, Object>> safeRows(Scope scope, String st, String et, String dataset,
                                               List<String> namespaces, String nameField,
                                               Map<String, String> fields) throws IOException {
        try {
            return latestRows(client, index, scope, st, et, dataset, namespaces, null,
                    keys("namespace", "kubernetes.namespace", "name", nameField), fields);
        } catch (ElasticsearchException e) {
            return new ArrayList<>();
        }
    }

    private static void finish(Map<String, Object> r, String kind, Long desired, Long ready,
                               String status, String reason) {
        r.put("kind", kind);
        r.put("desired", desired);
        r.put("ready", ready);
        r.put("status", status);
        r.put("statusReason", reason);
    }

    private static long num(Object value) {
        Double d = number(value);
        return d == null ? 0 : d.longValue();
    }
}