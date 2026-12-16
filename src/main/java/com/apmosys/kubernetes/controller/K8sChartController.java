package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.ApiServerService;
import com.apmosys.kubernetes.service.ClusterResolver;
import com.apmosys.kubernetes.service.UsageChartService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;


@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/chart")
@RequiredArgsConstructor
public class K8sChartController {

    private final ClusterResolver resolver;
    private final UsageChartService charts;
    private final ApiServerService apiServer;

    @GetMapping("/cluster")
    public ResponseEntity<ServiceResponse> cluster(@RequestParam String cluster, @RequestParam String st,
                                                   @RequestParam String et, @RequestParam(required = false) String resolution,
                                                   @RequestParam(required = false) String aggregation) throws IOException {
        return ok(charts.getClusterUsage(resolver.cluster(cluster), st, et, resolution, aggregation));
    }

    @GetMapping("/nodes")
    public ResponseEntity<ServiceResponse> nodes(@RequestParam String cluster, @RequestParam String st,
                                                 @RequestParam String et, @RequestParam(required = false) String resolution,
                                                 @RequestParam(required = false) String aggregation) throws IOException {
        return ok(charts.getNodesUsage(resolver.cluster(cluster), st, et, resolution, aggregation));
    }

    @GetMapping("/node")
    public ResponseEntity<ServiceResponse> node(@RequestParam String node, @RequestParam String st,
                                                @RequestParam String et, @RequestParam(required = false) String resolution,
                                                @RequestParam(required = false) String aggregation) throws IOException {
        return ok(charts.getNodeUsage(resolver.node(node), st, et, resolution, aggregation));
    }

    @GetMapping("/namespace")
    public ResponseEntity<ServiceResponse> namespace(@RequestParam String cluster, @RequestParam String st,
                                                     @RequestParam String et, @RequestParam String namespace,
                                                     @RequestParam(required = false) String resolution,
                                                     @RequestParam(required = false) String aggregation) throws IOException {
        return ok(charts.getNamespaceUsage(resolver.cluster(cluster), st, et, resolution, aggregation, namespace));
    }

    /** kind: Deployment (default), DaemonSet, ReplicaSet. */
    @GetMapping("/workload")
    public ResponseEntity<ServiceResponse> workload(@RequestParam String cluster, @RequestParam String st,
                                                    @RequestParam String et, @RequestParam String namespace, @RequestParam String name,
                                                    @RequestParam(required = false) String kind, @RequestParam(required = false) String resolution,
                                                    @RequestParam(required = false) String aggregation) throws IOException {
        return ok(charts.getWorkloadUsage(resolver.cluster(cluster), st, et, resolution, aggregation, namespace, name, kind));
    }

    @GetMapping("/pod")
    public ResponseEntity<ServiceResponse> pod(@RequestParam String cluster, @RequestParam String st,
                                               @RequestParam String et, @RequestParam String namespace, @RequestParam String pod,
                                               @RequestParam(required = false) String resolution,
                                               @RequestParam(required = false) String aggregation) throws IOException {
        return ok(charts.getPodUsage(resolver.cluster(cluster), st, et, resolution, aggregation, namespace, pod));
    }

    @GetMapping("/apiserver")
    public ResponseEntity<ServiceResponse> apiServer(@RequestParam String cluster, @RequestParam String st,
                                                     @RequestParam String et, @RequestParam(required = false) String resolution,
                                                     @RequestParam(required = false) String aggregation) throws IOException {
        return ok(apiServer.getHealth(resolver.cluster(cluster), st, et, resolution, aggregation));
    }

    private ResponseEntity<ServiceResponse> ok(Object data) {
        ServiceResponse response = new ServiceResponse();
        response.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        response.setServiceResponse(data);
        return ResponseEntity.ok(response);
    }
}