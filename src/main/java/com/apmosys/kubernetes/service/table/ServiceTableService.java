package com.apmosys.kubernetes.service.table;

import com.apmosys.kubernetes.util.Scope;
import com.apmosys.kubernetes.util.SnapshotCache;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;

import static com.apmosys.kubernetes.util.TableHelper.*;

@Service
@RequiredArgsConstructor
public class ServiceTableService {

    private final ElasticsearchClient client;
    private final SnapshotCache cache;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    public List<Map<String, Object>> getServices(Scope scope, String st, String et,
                                                 List<String> namespaces) throws IOException {
        return cache.rows(SnapshotCache.key("services", scope, st, et, namespaces, null),
                () -> loadServices(scope, st, et, namespaces));
    }

    private List<Map<String, Object>> loadServices(Scope scope, String st, String et,
                                                   List<String> namespaces) throws IOException {

        List<Map<String, Object>> rows = latestRows(client, index, scope, st, et,
                "kubernetes.state_service", namespaces, null,
                keys("namespace", "kubernetes.namespace",
                        "name", "kubernetes.service.name"),
                Map.of("type", "kubernetes.service.type",
                        "clusterIp", "kubernetes.service.cluster_ip",
                        "externalIp", "kubernetes.service.ingress_ip",
                        "createdAt", "kubernetes.service.created"));

        rows.forEach(r -> {
            r.put("ports", null);   // not collected
            r.put("age", age(r.get("createdAt"), et));
        });
        return rows;
    }
}