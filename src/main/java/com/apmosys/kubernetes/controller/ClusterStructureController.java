package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.ClusterResolver;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Cluster dropdown: cluster name -> its nodes (from MySQL). */
@RestController
@CrossOrigin("*")

///kubernetes/api/clusters"
@RequestMapping("/api/k8s/clusters")
@RequiredArgsConstructor
public class ClusterStructureController {

    private final ClusterResolver resolver;

    @GetMapping
    public ResponseEntity<ServiceResponse> clusters() {
        ServiceResponse response = new ServiceResponse();
        response.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        response.setServiceResponse(resolver.structure());
        return ResponseEntity.ok(response);
    }
}