package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.ClusterResolver;
import com.apmosys.kubernetes.service.DetailsService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;


@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/details")
@RequiredArgsConstructor
public class K8sDetailsController {

    private final ClusterResolver resolver;
    private final DetailsService details;

    @GetMapping("/namespace")
    public ResponseEntity<ServiceResponse> namespace(@RequestParam String cluster, @RequestParam String st,
                                                     @RequestParam String et, @RequestParam String namespace) throws IOException {
        return ok(details.getNamespaceDetails(resolver.cluster(cluster), st, et, namespace));
    }

    @GetMapping("/pod")
    public ResponseEntity<ServiceResponse> pod(@RequestParam String cluster, @RequestParam String st,
                                               @RequestParam String et, @RequestParam String namespace, @RequestParam String pod) throws IOException {
        return ok(details.getPodDetails(resolver.cluster(cluster), st, et, namespace, pod));
    }

    @GetMapping("/node")
    public ResponseEntity<ServiceResponse> node(@RequestParam String node, @RequestParam String st,
                                                @RequestParam String et) throws IOException {
        return ok(details.getNodeDetails(resolver.node(node), st, et));
    }

    /** kind: Deployment, DaemonSet, StatefulSet, ReplicaSet, Job, CronJob. */
    @GetMapping("/workload")
    public ResponseEntity<ServiceResponse> workload(@RequestParam String cluster, @RequestParam String st,
                                                    @RequestParam String et, @RequestParam String namespace, @RequestParam String kind,
                                                    @RequestParam String name) throws IOException {
        return ok(details.getWorkloadDetails(resolver.cluster(cluster), st, et, namespace, kind, name));
    }

    private ResponseEntity<ServiceResponse> ok(Object data) {
        ServiceResponse response = new ServiceResponse();
        response.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        response.setServiceResponse(data);
        return ResponseEntity.ok(response);
    }
}