package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.ClusterResolver;
import com.apmosys.kubernetes.service.ServiceDetailService;
import com.apmosys.kubernetes.service.table.*;
import com.apmosys.kubernetes.util.Pagination;
import com.apmosys.kubernetes.util.Scope;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static com.apmosys.kubernetes.util.RequestParams.one;

@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/table")
@RequiredArgsConstructor
public class K8sTableController {

    /*
     * Every list below accepts optional "page" (starts at 1) and "size". With "page" the serviceResponse is
     * { rows, page, size, totalRows, totalPages }; without it, the plain list as before.
     */

    private final ClusterResolver resolver;
    private final PvcTableService pvcTableService;
    private final ContainerTableService containerTableService;
    private final PodTableService podTableService;
    private final NodeTableService nodeTableService;
    private final NamespaceTableService namespaceTableService;
    private final ServiceTableService serviceTableService;
    private final LogTableService logTableService;
    private final WorkloadTableService workloadTableService;
    private final ServiceDetailService serviceDetailService;
    private final TopTableService topTableService;
    private final EventTableService eventTableService;
    private final QuotaTableService quotaTableService;
    private final RelatedTableService relatedTableService;

    /* ---------- cluster pages ---------- */

    @GetMapping("/nodes")
    public ResponseEntity<ServiceResponse> nodes(@RequestParam String cluster, @RequestParam String st,
                                                 @RequestParam String et,
                                                 @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        return ok(Pagination.apply(nodeTableService.getNodes(resolver.cluster(cluster), st, et),
                page, size, "name"));
    }

    @GetMapping("/namespaces")
    public ResponseEntity<ServiceResponse> namespaces(@RequestParam String cluster, @RequestParam String st,
                                                      @RequestParam String et,
                                                      @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        List<Map<String, Object>> rows = namespaceTableService.getNamespaces(resolver.cluster(cluster), st, et, null);
        rows.forEach(r -> r.put("cluster", cluster));
        return ok(Pagination.apply(rows, page, size, "name"));
    }

    /** Cluster overview > Top CPU / Memory consumers: { cpu: [...], memory: [...] }. */
    @GetMapping("/topWorkloads")
    public ResponseEntity<ServiceResponse> topWorkloads(@RequestParam String cluster, @RequestParam String st,
                                                        @RequestParam String et) throws IOException {
        return ok(topTableService.getTopWorkloads(resolver.cluster(cluster), st, et));
    }

    /** Cluster overview > Top namespaces (tabs Pods, CPU, Memory, Restarts): one block per tab. */
    @GetMapping("/topNamespaces")
    public ResponseEntity<ServiceResponse> topNamespaces(@RequestParam String cluster, @RequestParam String st,
                                                         @RequestParam String et) throws IOException {
        return ok(topTableService.getTopNamespaces(resolver.cluster(cluster), st, et));
    }

    /** Cluster overview > Cluster events. Empty until the Metricbeat event metricset is enabled. */
    @GetMapping("/clusterEvents")
    public ResponseEntity<ServiceResponse> clusterEvents(@RequestParam String cluster, @RequestParam String st,
                                                         @RequestParam String et,
                                                         @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        return ok(Pagination.apply(eventTableService.getEvents(resolver.cluster(cluster), st, et, null),
                page, size));
    }

    /** Namespace details > Events. Empty until the Metricbeat event metricset is enabled. */
    @GetMapping("/namespaceEvents")
    public ResponseEntity<ServiceResponse> namespaceEvents(@RequestParam String cluster, @RequestParam String st,
                                                           @RequestParam String et, @RequestParam String namespace,
                                                           @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        return ok(Pagination.apply(eventTableService.getEvents(resolver.cluster(cluster), st, et, namespace),
                page, size));
    }

    /** Namespace details > Quotas. Empty until the Metricbeat state_resourcequota metricset is enabled. */
    @GetMapping("/quotas")
    public ResponseEntity<ServiceResponse> quotas(@RequestParam String cluster, @RequestParam String st,
                                                  @RequestParam String et, @RequestParam String namespace,
                                                  @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        return ok(Pagination.apply(quotaTableService.getQuotas(resolver.cluster(cluster), st, et, one(namespace)),
                page, size, "name", "resource"));
    }

    /** Workload details > Services (services that select the workload's pods). kind: Deployment (default), DaemonSet, ReplicaSet. */
    @GetMapping("/workloadServices")
    public ResponseEntity<ServiceResponse> workloadServices(@RequestParam String cluster, @RequestParam String st,
                                                            @RequestParam String et, @RequestParam String namespace, @RequestParam String name,
                                                            @RequestParam(required = false) String kind,
                                                            @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        return ok(Pagination.apply(relatedTableService.getWorkloadServices(resolver.cluster(cluster), st, et, namespace, name, kind),
                page, size, "namespace", "name"));
    }

    /** Workload details > Logs (logs of the workload's pods). */
    @GetMapping("/workloadLogs")
    public ResponseEntity<ServiceResponse> workloadLogs(@RequestParam String cluster, @RequestParam String st,
                                                        @RequestParam String et, @RequestParam String namespace, @RequestParam String name,
                                                        @RequestParam(required = false) String kind, @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size)
            throws IOException {
        Scope scope = resolver.cluster(cluster);
        if (page == null) {
            return ok(relatedTableService.getWorkloadLogs(scope, st, et, namespace, name, kind, size));
        }
        return ok(relatedTableService.getWorkloadLogPage(scope, st, et, namespace, name, kind, page, size));
    }

    /** Workload details > Events. Empty until the Metricbeat event metricset is enabled. */
    @GetMapping("/workloadEvents")
    public ResponseEntity<ServiceResponse> workloadEvents(@RequestParam String cluster, @RequestParam String st,
                                                          @RequestParam String et, @RequestParam String namespace, @RequestParam String name,
                                                          @RequestParam(required = false) String kind,
                                                          @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        return ok(Pagination.apply(relatedTableService.getWorkloadEvents(resolver.cluster(cluster), st, et, namespace, name, kind),
                page, size));
    }

    /** Service details > Logs (logs of the pods the service selects). */
    @GetMapping("/serviceLogs")
    public ResponseEntity<ServiceResponse> serviceLogs(@RequestParam String cluster, @RequestParam String st,
                                                       @RequestParam String et, @RequestParam String namespace, @RequestParam String service,
                                                       @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        Scope scope = resolver.cluster(cluster);
        if (page == null) {
            return ok(relatedTableService.getServiceLogs(scope, st, et, namespace, service, size));
        }
        return ok(relatedTableService.getServiceLogPage(scope, st, et, namespace, service, page, size));
    }

    /** Service details > Events. Empty until the Metricbeat event metricset is enabled. */
    @GetMapping("/serviceEvents")
    public ResponseEntity<ServiceResponse> serviceEvents(@RequestParam String cluster, @RequestParam String st,
                                                         @RequestParam String et, @RequestParam String namespace, @RequestParam String service,
                                                         @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size)
            throws IOException {
        return ok(Pagination.apply(relatedTableService.getServiceEvents(resolver.cluster(cluster), st, et, namespace, service),
                page, size));
    }

    /** Pod details > Pod events. Empty until the Metricbeat event metricset is enabled. */
    @GetMapping("/podEvents")
    public ResponseEntity<ServiceResponse> podEvents(@RequestParam String cluster, @RequestParam String st,
                                                     @RequestParam String et, @RequestParam String namespace, @RequestParam String pod,
                                                     @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        return ok(Pagination.apply(relatedTableService.getPodEvents(resolver.cluster(cluster), st, et, namespace, pod),
                page, size));
    }

    /** Workloads page (no namespace) or namespace details > Workloads. */
    @GetMapping("/workloads")
    public ResponseEntity<ServiceResponse> workloads(@RequestParam String cluster, @RequestParam String st,
                                                     @RequestParam String et, @RequestParam(required = false) String namespace,
                                                     @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        return ok(Pagination.apply(workloadTableService.getWorkloads(resolver.cluster(cluster), st, et, one(namespace)),
                page, size, "namespace", "name", "type"));
    }

    /** Workload details > Pods. kind: Deployment (default), DaemonSet, ReplicaSet. */
    @GetMapping("/workloadPods")
    public ResponseEntity<ServiceResponse> workloadPods(@RequestParam String cluster, @RequestParam String st,
                                                        @RequestParam String et, @RequestParam String namespace, @RequestParam String name,
                                                        @RequestParam(required = false) String kind,
                                                        @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        return ok(Pagination.apply(workloadTableService.getWorkloadPods(resolver.cluster(cluster), st, et, namespace, name, kind),
                page, size, "namespace", "name"));
    }

    /** Namespace details > Services. */
    @GetMapping("/services")
    public ResponseEntity<ServiceResponse> services(@RequestParam String cluster, @RequestParam String st,
                                                    @RequestParam String et, @RequestParam String namespace,
                                                    @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        return ok(Pagination.apply(serviceTableService.getServices(resolver.cluster(cluster), st, et, one(namespace)),
                page, size, "namespace", "name"));
    }

    @GetMapping("/serviceDetails")
    public ResponseEntity<ServiceResponse> serviceDetails(@RequestParam String cluster, @RequestParam String st,
                                                          @RequestParam String et, @RequestParam String namespace, @RequestParam String service)
            throws IOException {
        return ok(serviceDetailService.getServiceDetails(resolver.cluster(cluster), st, et, namespace, service));
    }

    /** Namespace details > PVCs. */
    @GetMapping("/pvcs")
    public ResponseEntity<ServiceResponse> pvcs(@RequestParam String cluster, @RequestParam String st,
                                                @RequestParam String et, @RequestParam String namespace,
                                                @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        return ok(Pagination.apply(pvcTableService.getPvcs(resolver.cluster(cluster), st, et, one(namespace)),
                page, size, "namespace", "name"));
    }

    /** Pod details > Containers. */
    @GetMapping("/containers")
    public ResponseEntity<ServiceResponse> containers(@RequestParam String cluster, @RequestParam String st,
                                                      @RequestParam String et, @RequestParam String namespace, @RequestParam String pod,
                                                      @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        return ok(Pagination.apply(containerTableService.getContainers(resolver.cluster(cluster), st, et, one(namespace), one(pod)),
                page, size, "namespace", "pod", "name"));
    }

    /** Pod details > Volume mounts. */
    @GetMapping("/podVolumes")
    public ResponseEntity<ServiceResponse> podVolumes(@RequestParam String cluster, @RequestParam String st,
                                                      @RequestParam String et, @RequestParam String namespace, @RequestParam String pod,
                                                      @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        return ok(Pagination.apply(podTableService.getPodVolumes(resolver.cluster(cluster), st, et, one(namespace), one(pod)),
                page, size, "namespace", "pod", "name"));
    }

    /** Logs of a pod (namespace + pod) or of a namespace (namespace only). */
    @GetMapping("/logs")
    public ResponseEntity<ServiceResponse> logs(@RequestParam String cluster, @RequestParam String st,
                                                @RequestParam String et, @RequestParam String namespace, @RequestParam(required = false) String pod,
                                                @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        Scope scope = resolver.cluster(cluster);
        if (page == null) {
            return ok(logTableService.getLogs(scope, st, et, one(namespace), one(pod), size));
        }
        return ok(logTableService.getLogPage(scope, st, et, one(namespace), one(pod), page, size));
    }

    /* ---------- node pages ---------- */

    /** Node details > Pods. namespace is an optional filter. */
    @GetMapping("/pods")
    public ResponseEntity<ServiceResponse> pods(@RequestParam String node, @RequestParam String st,
                                                @RequestParam String et, @RequestParam(required = false) String namespace,
                                                @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        return ok(Pagination.apply(podTableService.getPods(resolver.node(node), st, et, one(namespace), null),
                page, size, "namespace", "name"));
    }

    /** Node details > Events. Empty until the Metricbeat event metricset is enabled. */
    @GetMapping("/nodeEvents")
    public ResponseEntity<ServiceResponse> nodeEvents(@RequestParam String node, @RequestParam String st,
                                                      @RequestParam String et,
                                                      @RequestParam(required = false) Integer page, @RequestParam(required = false) Integer size) throws IOException {
        return ok(Pagination.apply(relatedTableService.getNodeEvents(resolver.clusterOfNode(node), st, et, node),
                page, size));
    }

    /** Node details > Conditions. */
    @GetMapping("/nodeConditions")
    public ResponseEntity<ServiceResponse> nodeConditions(@RequestParam String node, @RequestParam String st,
                                                          @RequestParam String et) throws IOException {
        return ok(nodeTableService.getConditions(resolver.node(node), st, et));
    }

    private ResponseEntity<ServiceResponse> ok(Object data) {
        ServiceResponse response = new ServiceResponse();
        response.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        response.setServiceResponse(data);
        return ResponseEntity.ok(response);
    }
}