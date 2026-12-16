package com.apmosys.kubernetes.service.table;

import com.apmosys.kubernetes.util.Scope;
import com.apmosys.kubernetes.util.SnapshotCache;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;

import static com.apmosys.kubernetes.util.TableHelper.*;

@Service
@RequiredArgsConstructor
public class ContainerTableService {

    private final ElasticsearchClient client;
    private final SnapshotCache cache;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    /** One row per container: state from kube-state-metrics + usage from kubelet. */
    public List<Map<String, Object>> getContainers(Scope scope, String st, String et,
                                                   List<String> namespaces, List<String> pods) throws IOException {
        return cache.rows(SnapshotCache.key("containers", scope, st, et, namespaces, pods),
                () -> loadContainers(scope, st, et, namespaces, pods));
    }

    private List<Map<String, Object>> loadContainers(Scope scope, String st, String et,
                                                     List<String> namespaces, List<String> pods) throws IOException {

        LinkedHashMap<String, String> keys = keys(
                "namespace", "kubernetes.namespace",
                "pod", "kubernetes.pod.name",
                "name", "kubernetes.container.name");

        List<Map<String, Object>> containers = latestRows(client, index, scope, st, et,
                "kubernetes.state_container", namespaces, pods, keys,
                // Map.ofEntries because Map.of takes at most 10 pairs; latestRows reads them in chunks of 10
                Map.ofEntries(
                        Map.entry("image", "container.image.name"),
                        Map.entry("type", "kubernetes.container.type"),
                        Map.entry("state", "kubernetes.container.status.phase"),
                        Map.entry("reason", "kubernetes.container.status.reason"),
                        Map.entry("isReady", "kubernetes.container.status.ready"),
                        Map.entry("restarts", "kubernetes.container.status.restarts"),
                        Map.entry("cpuRequestCores", "kubernetes.container.cpu.request.cores"),
                        Map.entry("cpuLimitCores", "kubernetes.container.cpu.limit.cores"),
                        Map.entry("memoryRequestBytes", "kubernetes.container.memory.request.bytes"),
                        Map.entry("memoryLimitBytes", "kubernetes.container.memory.limit.bytes"),
                        // owner of the container's pod, used to roll requests/limits up to a DaemonSet
                        Map.entry("daemonset", "kubernetes.daemonset.name")));

        // kubelet usage of the container. The extra memory / filesystem fields feed the pod breakdown; if the index
        // does not map one of them, fall back to the two basic fields so the container table keeps working.
        List<Map<String, Object>> usageRows;
        try {
            usageRows = latestRows(client, index, scope, st, et, "kubernetes.container", namespaces, pods, keys,
                    Map.of("cpuNanocores", "kubernetes.container.cpu.usage.nanocores",
                            "memoryBytes", "kubernetes.container.memory.workingset.bytes",
                            "memoryUsageBytes", "kubernetes.container.memory.usage.bytes",
                            "memoryRssBytes", "kubernetes.container.memory.rss.bytes",
                            "rootfsUsedBytes", "kubernetes.container.rootfs.used.bytes",
                            "logsUsedBytes", "kubernetes.container.logs.used.bytes"));
        } catch (ElasticsearchException e) {
            usageRows = latestRows(client, index, scope, st, et, "kubernetes.container", namespaces, pods, keys,
                    Map.of("cpuNanocores", "kubernetes.container.cpu.usage.nanocores",
                            "memoryBytes", "kubernetes.container.memory.workingset.bytes"));
        }
        Map<String, Map<String, Object>> usage = indexBy(usageRows, "namespace", "pod", "name");

        for (Map<String, Object> c : containers) {
            Map<String, Object> u = usage.getOrDefault(id(c, "namespace", "pod", "name"), Map.of());
            Double nanocores = number(u.get("cpuNanocores"));

            c.put("state", capitalize(c.get("state")));
            c.put("ready", isTrue(c.get("isReady")) ? "1/1" : "0/1");
            c.put("cpuMillicores", nanocores == null ? null : round(nanocores / 1_000_000));
            c.put("memoryBytes", u.get("memoryBytes"));
            c.put("memoryUsageBytes", u.get("memoryUsageBytes"));
            c.put("memoryRssBytes", u.get("memoryRssBytes"));
            c.put("rootfsUsedBytes", u.get("rootfsUsedBytes"));
            c.put("logsUsedBytes", u.get("logsUsedBytes"));
        }
        return containers;
    }
}