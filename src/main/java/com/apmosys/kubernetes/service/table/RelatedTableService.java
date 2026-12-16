package com.apmosys.kubernetes.service.table;

import com.apmosys.kubernetes.service.ServiceDetailService;
import com.apmosys.kubernetes.service.table.EventTableService.Target;
import com.apmosys.kubernetes.util.PageResult;
import com.apmosys.kubernetes.util.Pagination;
import com.apmosys.kubernetes.util.Scope;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;

/**
 * Tables of a workload page or a service page that belong to "the pods of that workload / service":
 * services, logs and events. Each one first finds the pods, then reuses the normal table service.
 */
@Service
@RequiredArgsConstructor
public class RelatedTableService {

    private final WorkloadTableService workloadTableService;
    private final ServiceDetailService serviceDetailService;
    private final LogTableService logTableService;
    private final EventTableService eventTableService;

    /* ---------- workload page ---------- */

    /** Services that select the pods of the workload. kind: Deployment (default), DaemonSet, ReplicaSet. */
    public List<Map<String, Object>> getWorkloadServices(Scope scope, String st, String et, String namespace,
                                                         String name, String kind) throws IOException {
        List<String> pods = podNames(workloadTableService.getWorkloadPods(scope, st, et, namespace, name, kind));
        return serviceDetailService.servicesOfPods(scope, st, et, namespace, pods);
    }

    public List<Map<String, Object>> getWorkloadLogs(Scope scope, String st, String et, String namespace,
                                                     String name, String kind, Integer size) throws IOException {
        List<String> pods = podNames(workloadTableService.getWorkloadPods(scope, st, et, namespace, name, kind));
        return pods.isEmpty() ? List.of() : logTableService.getLogs(scope, st, et, List.of(namespace), pods, size);
    }

    public PageResult<Map<String, Object>> getWorkloadLogPage(Scope scope, String st, String et, String namespace,
                                                              String name, String kind, int page, Integer size) throws IOException {
        Pagination.checkPage(page);
        List<String> pods = podNames(workloadTableService.getWorkloadPods(scope, st, et, namespace, name, kind));
        if (pods.isEmpty()) {   // no pods: an empty page, not "every log of the namespace"
            return PageResult.of(List.of(), page, size == null || size < 1 ? Pagination.DEFAULT_SIZE : size, 0);
        }
        return logTableService.getLogPage(scope, st, et, List.of(namespace), pods, page, size);
    }

    /** Events about the workload itself, its ReplicaSets and its pods. */
    public List<Map<String, Object>> getWorkloadEvents(Scope scope, String st, String et, String namespace,
                                                       String name, String kind) throws IOException {
        List<Map<String, Object>> pods = workloadTableService.getWorkloadPods(scope, st, et, namespace, name, kind);
        List<Target> targets = new ArrayList<>();
        targets.add(new Target(kind == null || kind.isBlank() ? "Deployment" : kind, name));
        for (Map<String, Object> pod : pods) {
            targets.add(new Target("Pod", String.valueOf(pod.get("name"))));
            if (pod.get("replicaSet") != null) targets.add(new Target("ReplicaSet", String.valueOf(pod.get("replicaSet"))));
        }
        return eventTableService.getEvents(scope, st, et, namespace, targets);
    }

    /* ---------- service page ---------- */

    /** Logs of the pods the service selects. */
    public List<Map<String, Object>> getServiceLogs(Scope scope, String st, String et, String namespace,
                                                    String service, Integer size) throws IOException {
        List<String> pods = serviceDetailService.servedPodNames(scope, st, et, namespace, service);
        return pods == null || pods.isEmpty() ? List.of()
                : logTableService.getLogs(scope, st, et, List.of(namespace), pods, size);
    }

    public PageResult<Map<String, Object>> getServiceLogPage(Scope scope, String st, String et, String namespace,
                                                             String service, int page, Integer size) throws IOException {
        Pagination.checkPage(page);
        List<String> pods = serviceDetailService.servedPodNames(scope, st, et, namespace, service);
        if (pods == null || pods.isEmpty()) {   // no pods: an empty page, not "every log of the namespace"
            return PageResult.of(List.of(), page, size == null || size < 1 ? Pagination.DEFAULT_SIZE : size, 0);
        }
        return logTableService.getLogPage(scope, st, et, List.of(namespace), pods, page, size);
    }

    public List<Map<String, Object>> getServiceEvents(Scope scope, String st, String et, String namespace,
                                                      String service) throws IOException {
        return eventTableService.getEvents(scope, st, et, namespace, List.of(new Target("Service", service)));
    }

    /* ---------- pod and node pages ---------- */

    public List<Map<String, Object>> getPodEvents(Scope scope, String st, String et, String namespace,
                                                  String pod) throws IOException {
        return eventTableService.getEvents(scope, st, et, namespace, List.of(new Target("Pod", pod)));
    }

    /** Scope must be the cluster scope of the node's cluster: events are collected once per cluster. */
    public List<Map<String, Object>> getNodeEvents(Scope clusterScope, String st, String et,
                                                   String node) throws IOException {
        return eventTableService.getEvents(clusterScope, st, et, null, List.of(new Target("Node", node)));
    }

    private List<String> podNames(List<Map<String, Object>> pods) {
        return pods.stream().map(p -> String.valueOf(p.get("name"))).toList();
    }
}