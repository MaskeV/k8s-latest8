package com.apmosys.kubernetes.controller;



import com.apmosys.kubernetes.service.ClusterInventoryService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.util.List;


@RestController
@RequiredArgsConstructor
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/inventory")
public class ClusterInventoryController {

    private final ClusterInventoryService clusterInventoryService;


    @GetMapping("/clusters")
    public ResponseEntity<ServiceResponse> getClusters(@RequestParam(required = false) String st,
                                                       @RequestParam(required = false) String et,
                                                       @RequestParam(required = false) List<Integer> appIds) throws IOException {
        return ServiceResponse.wrapResponse(clusterInventoryService.getClusters(st, et, appIds));
    }
}