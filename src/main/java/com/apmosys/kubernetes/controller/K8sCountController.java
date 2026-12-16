package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.ClusterResolver;
import com.apmosys.kubernetes.service.K8sCountService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;

import static com.apmosys.kubernetes.util.RequestParams.one;

/** Count / summary cards. All GET. Cluster pages send "cluster", node details sends "node". */
@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/count")
@RequiredArgsConstructor
public class K8sCountController {

    private final ClusterResolver resolver;
    private final K8sCountService countService;

    /** Cluster list page: one row per cluster (nodes, namespaces, workloads, services, pods, version, health). */
    @GetMapping("/clusters")
    public ResponseEntity<ServiceResponse> clusters(@RequestParam String st, @RequestParam String et)
            throws IOException {
        return ok(countService.getClustersCounts(st, et));
    }

    @GetMapping("/cluster")
    public ResponseEntity<ServiceResponse> cluster(@RequestParam String cluster, @RequestParam String st,
                                                   @RequestParam String et) throws IOException {
        return ok(countService.getClusterCounts(resolver.cluster(cluster), st, et));
    }

    /** Nodes page cards, node health and node conditions. */
    @GetMapping("/nodes")
    public ResponseEntity<ServiceResponse> nodes(@RequestParam String cluster, @RequestParam String st,
                                                 @RequestParam String et) throws IOException {
        return ok(countService.getNodesCounts(resolver.cluster(cluster), st, et));
    }

    /** Node details KPI cards. */
    @GetMapping("/node")
    public ResponseEntity<ServiceResponse> node(@RequestParam String node, @RequestParam String st,
                                                @RequestParam String et) throws IOException {
        return ok(countService.getNodeCounts(resolver.node(node), st, et));
    }

    @GetMapping("/namespaces")
    public ResponseEntity<ServiceResponse> namespaces(@RequestParam String cluster, @RequestParam String st,
                                                      @RequestParam String et) throws IOException {
        return ok(countService.getNamespacesCounts(resolver.cluster(cluster), st, et, null));
    }

    @GetMapping("/namespace")
    public ResponseEntity<ServiceResponse> namespace(@RequestParam String cluster, @RequestParam String st,
                                                     @RequestParam String et, @RequestParam String namespace) throws IOException {
        return ok(countService.getNamespaceCounts(resolver.cluster(cluster), st, et, one(namespace)));
    }

    /** Workloads page cards (no namespace) or the same cards for one namespace. */
    @GetMapping("/workloads")
    public ResponseEntity<ServiceResponse> workloads(@RequestParam String cluster, @RequestParam String st,
                                                     @RequestParam String et, @RequestParam(required = false) String namespace) throws IOException {
        return ok(countService.getWorkloadsCounts(resolver.cluster(cluster), st, et, one(namespace)));
    }

    /** kind: Deployment, DaemonSet, StatefulSet, ReplicaSet, Job, CronJob. */
    @GetMapping("/workload")
    public ResponseEntity<ServiceResponse> workload(@RequestParam String cluster, @RequestParam String st,
                                                    @RequestParam String et, @RequestParam String namespace, @RequestParam String kind,
                                                    @RequestParam String name) throws IOException {
        return ok(countService.getWorkloadCounts(resolver.cluster(cluster), st, et, one(namespace), kind, name));
    }

    @GetMapping("/pod")
    public ResponseEntity<ServiceResponse> pod(@RequestParam String cluster, @RequestParam String st,
                                               @RequestParam String et, @RequestParam String namespace, @RequestParam String pod) throws IOException {
        return ok(countService.getPodCounts(resolver.cluster(cluster), st, et, one(namespace), one(pod)));
    }

    private ResponseEntity<ServiceResponse> ok(Object data) {
        ServiceResponse response = new ServiceResponse();
        response.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        response.setServiceResponse(data);
        return ResponseEntity.ok(response);
    }
}