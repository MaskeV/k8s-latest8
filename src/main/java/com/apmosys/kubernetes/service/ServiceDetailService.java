package com.apmosys.kubernetes.service;

import com.apmosys.kubernetes.util.Scope;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import com.apmosys.kubernetes.service.table.ServiceTableService;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.EsLatest;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

import static com.apmosys.kubernetes.util.EsLatest.path;
import static com.apmosys.kubernetes.util.EsLatest.str;
import static com.apmosys.kubernetes.util.TableHelper.capitalize;
import static com.apmosys.kubernetes.util.TableHelper.tableQuery;


@Service
@RequiredArgsConstructor
public class ServiceDetailService {

    private static final int MAX_DOCS = 1000;

    private final ElasticsearchClient client;
    private final ServiceTableService serviceTableService;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    public Map<String, Object> getServiceDetails(Scope scope, String st, String et, String namespace,
                                                 String service) throws IOException {
        Map<String, Object> row = serviceTableService.getServices(scope, st, et, List.of(namespace)).stream()
                .filter(r -> service.equals(r.get("name"))).findFirst().orElse(null);

        Map<String, String> selectors = selectorsOf(currentDocs(scope, st, et, "kubernetes.state_service",
                namespace, "kubernetes.service.name").get(service));
        List<Map<String, Object>> pods = selectors.isEmpty() ? null : podsMatching(scope, st, et, namespace, selectors);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("service", row);
        result.put("selectors", selectors.isEmpty() ? null : selectors);
        result.put("pods", pods);
        result.put("podCount", pods == null ? null : pods.size());
        result.put("endpoints", pods == null ? null : endpointsOf(pods));
        result.put("relatedServices", pods == null ? null : servicesOfPods(scope, st, et, namespace,
                pods.stream().map(p -> String.valueOf(p.get("name"))).toList()).stream()
                .filter(r -> !service.equals(r.get("name"))).toList());   // services that select the same pods
        result.put("ports", null);          // not collected
        result.put("traffic", null);        // not collected
        result.put("connections", null);    // not collected
        result.put("requestRate", null);    // not collected
        result.put("events", null);         // see the events API
        return result;
    }

    /** One endpoint per served pod that has an IP: ip, port (not collected), ready, node, pod. */
    private List<Map<String, Object>> endpointsOf(List<Map<String, Object>> pods) {
        List<Map<String, Object>> endpoints = new ArrayList<>();
        for (Map<String, Object> pod : pods) {
            if (pod.get("ip") == null) continue;
            String[] ready = String.valueOf(pod.get("ready")).split("/");
            boolean allReady = ready.length == 2 && !ready[0].equals("0") && ready[0].equals(ready[1])
                    && "Running".equals(pod.get("status"));
            Map<String, Object> e = new LinkedHashMap<>();
            e.put("ip", pod.get("ip"));
            e.put("port", null);            // service ports are not collected
            e.put("ready", allReady);
            e.put("node", pod.get("node"));
            e.put("pod", pod.get("name"));
            endpoints.add(e);
        }
        return endpoints;
    }

    /** Names of the pods a service selects; null when the service has no selector. */
    public List<String> servedPodNames(Scope scope, String st, String et, String namespace,
                                       String service) throws IOException {
        Map<String, String> selectors = selectorsOf(currentDocs(scope, st, et, "kubernetes.state_service",
                namespace, "kubernetes.service.name").get(service));
        if (selectors.isEmpty()) return null;
        return podsMatching(scope, st, et, namespace, selectors).stream().map(p -> String.valueOf(p.get("name"))).toList();
    }

    /** Services of the namespace (table rows) whose selector matches the labels of at least one of the pods. */
    public List<Map<String, Object>> servicesOfPods(Scope scope, String st, String et, String namespace,
                                                    List<String> podNames) throws IOException {
        List<Map<String, Object>> result = new ArrayList<>();
        if (podNames.isEmpty()) return result;

        Map<String, Map<String, Object>> podDocs = currentDocs(scope, st, et, "kubernetes.state_pod",
                namespace, "kubernetes.pod.name");
        List<Map<?, ?>> podLabels = new ArrayList<>();
        for (String pod : podNames) {
            if (podDocs.get(pod) != null && path(podDocs.get(pod), "kubernetes.labels") instanceof Map<?, ?> labels) {
                podLabels.add(labels);
            }
        }

        Map<String, Map<String, Object>> rows = new HashMap<>();
        serviceTableService.getServices(scope, st, et, List.of(namespace)).forEach(r -> rows.put((String) r.get("name"), r));

        Map<String, Map<String, Object>> serviceDocs = currentDocs(scope, st, et, "kubernetes.state_service",
                namespace, "kubernetes.service.name");
        for (Map.Entry<String, Map<String, Object>> service : serviceDocs.entrySet()) {
            Map<String, String> selectors = selectorsOf(service.getValue());
            if (selectors.isEmpty() || rows.get(service.getKey()) == null) continue;
            if (podLabels.stream().anyMatch(labels -> matches(selectors, labels))) result.add(rows.get(service.getKey()));
        }
        return result;
    }

    /* ---------- helpers ---------- */

    /** Newest document per entity (keyPath, e.g. the service name) of a dataset in the last minutes before et. */
    private Map<String, Map<String, Object>> currentDocs(Scope scope, String st, String et, String dataset,
                                                         String namespace, String keyPath) throws IOException {
        Instant end = CommonUtils.parseInstant(et);
        Instant start = CommonUtils.parseInstant(st);
        Instant latest = end.minus(Duration.ofMinutes(5));
        Instant from = start.isAfter(latest) ? start : latest;
        return EsLatest.latestDocsByKey(client, index,
                tableQuery(scope, from, end, dataset, List.of(namespace), null), keyPath, MAX_DOCS);
    }

    /** selector of a service (kubernetes.selectors.<label> = value); empty when there is none. */
    private Map<String, String> selectorsOf(Map<String, Object> serviceDoc) {
        Map<String, String> selectors = new LinkedHashMap<>();
        if (serviceDoc != null && path(serviceDoc, "kubernetes.selectors") instanceof Map<?, ?> found) {
            found.forEach((k, v) -> selectors.put(String.valueOf(k), String.valueOf(v)));
        }
        return selectors;
    }

    /** pods whose labels contain every selector entry */
    private List<Map<String, Object>> podsMatching(Scope scope, String st, String et, String namespace,
                                                   Map<String, String> selectors) throws IOException {
        List<Map<String, Object>> pods = new ArrayList<>();
        for (Map<String, Object> doc : currentDocs(scope, st, et, "kubernetes.state_pod",
                namespace, "kubernetes.pod.name").values()) {
            if (path(doc, "kubernetes.labels") instanceof Map<?, ?> labels && matches(selectors, labels)) {
                pods.add(podRow(doc));
            }
        }
        return pods;
    }

    private boolean matches(Map<String, String> selectors, Map<?, ?> labels) {
        for (Map.Entry<String, String> s : selectors.entrySet()) {
            if (!labels.containsKey(s.getKey()) || !s.getValue().equals(String.valueOf(labels.get(s.getKey())))) {
                return false;
            }
        }
        return true;
    }

    private Map<String, Object> podRow(Map<String, Object> doc) {
        Map<String, Object> pod = new LinkedHashMap<>();
        pod.put("name", str(path(doc, "kubernetes.pod.name")));
        pod.put("ip", str(path(doc, "kubernetes.pod.ip")));
        pod.put("node", str(path(doc, "kubernetes.node.name")));
        pod.put("status", capitalize(str(path(doc, "kubernetes.pod.status.phase"))));
        pod.put("ready", str(path(doc, "kubernetes.pod.status.ready")));
        return pod;
    }
}