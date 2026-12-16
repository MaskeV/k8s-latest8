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
public class PvcTableService {

    private final ElasticsearchClient client;
    private final SnapshotCache cache;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    public List<Map<String, Object>> getPvcs(Scope scope, String st, String et,
                                             List<String> namespaces) throws IOException {
        return cache.rows(SnapshotCache.key("pvcs", scope, st, et, namespaces, null),
                () -> loadPvcs(scope, st, et, namespaces));
    }

    private List<Map<String, Object>> loadPvcs(Scope scope, String st, String et,
                                               List<String> namespaces) throws IOException {

        List<Map<String, Object>> claims = latestRows(client, index, scope, st, et,
                "kubernetes.state_persistentvolumeclaim", namespaces, null,
                keys("namespace", "kubernetes.namespace",
                        "name", "kubernetes.persistentvolumeclaim.name"),
                Map.of("status", "kubernetes.persistentvolumeclaim.phase",
                        "storageClass", "kubernetes.persistentvolumeclaim.storage_class",
                        "accessMode", "kubernetes.persistentvolumeclaim.access_mode",
                        "volumeName", "kubernetes.persistentvolumeclaim.volume_name",
                        "requestedBytes", "kubernetes.persistentvolumeclaim.request_storage.bytes",
                        "createdAt", "kubernetes.persistentvolumeclaim.created"));

        // capacity is on the PersistentVolume (cluster scoped, so no namespace filter)
        Map<String, Map<String, Object>> volumes = indexBy(latestRows(client, index, scope, st, et,
                "kubernetes.state_persistentvolume", null, null,
                keys("volumeName", "kubernetes.persistentvolume.name"),
                Map.of("capacityBytes", "kubernetes.persistentvolume.capacity.bytes")), "volumeName");

        for (Map<String, Object> claim : claims) {
            Map<String, Object> volume = volumes.get(id(claim, "volumeName"));
            claim.put("capacityBytes", volume == null ? null : volume.get("capacityBytes"));
            claim.put("usedBytes", null);     // not collected per claim
            claim.put("usedPercent", null);   // not collected per claim
            claim.put("age", age(claim.get("createdAt"), et));
        }
        return claims;
    }
}