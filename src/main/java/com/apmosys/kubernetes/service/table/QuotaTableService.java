package com.apmosys.kubernetes.service.table;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import com.apmosys.kubernetes.util.Scope;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;

import static com.apmosys.kubernetes.util.TableHelper.*;


@Service
@RequiredArgsConstructor
public class QuotaTableService {

    private final ElasticsearchClient client;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    /** One row per quota and resource: name, resource, type (CPU | Memory | Pod | Object), used, hard, usedPct. */
    public List<Map<String, Object>> getQuotas(Scope scope, String st, String et, List<String> namespaces)
            throws IOException {
        List<Map<String, Object>> values = latestRows(client, index, scope, st, et,
                "kubernetes.state_resourcequota", namespaces, null,
                keys("namespace", "kubernetes.namespace",
                        "name", "kubernetes.resourcequota.name",
                        "resource", "kubernetes.resourcequota.resource",
                        "kind", "kubernetes.resourcequota.type"),
                Map.of("quota", "kubernetes.resourcequota.quota"));

        Map<String, Map<String, Object>> rows = new LinkedHashMap<>();
        for (Map<String, Object> v : values) {
            Map<String, Object> row = rows.computeIfAbsent(id(v, "namespace", "name", "resource"), k -> {
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("name", v.get("name"));
                r.put("resource", v.get("resource"));
                r.put("type", type(String.valueOf(v.get("resource"))));
                r.put("used", null);
                r.put("hard", null);
                return r;
            });
            if ("used".equals(v.get("kind"))) row.put("used", v.get("quota"));
            if ("hard".equals(v.get("kind"))) row.put("hard", v.get("quota"));
        }
        rows.values().forEach(r -> r.put("usedPct", percent(number(r.get("used")), number(r.get("hard")))));
        return new ArrayList<>(rows.values());
    }

    /** requests.cpu / limits.cpu -> CPU, requests.memory -> Memory, pods -> Pod, anything else -> Object. */
    private String type(String resource) {
        if (resource.contains("cpu")) return "CPU";
        if (resource.contains("memory")) return "Memory";
        if (resource.equals("pods")) return "Pod";
        return "Object";
    }
}