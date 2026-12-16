package com.apmosys.kubernetes.service.table;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.Scope;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;

import static com.apmosys.kubernetes.util.EsLatest.*;
import static com.apmosys.kubernetes.util.TableHelper.tableQuery;
import static com.apmosys.kubernetes.util.EsQueryService.termsFilter;

/**
 Data is not available right now (for future)
 */
@Service
@RequiredArgsConstructor
public class EventTableService {

    private static final int SIZE = 200;
    private static final String KIND = "kubernetes.event.involved_object.kind";
    private static final String NAME = "kubernetes.event.involved_object.name";
    private static final String NAMESPACE = "kubernetes.event.metadata.namespace";

    /** One object an event can be about, e.g. Pod/cart-7d4b. */
    public record Target(String kind, String name) {
    }

    private final ElasticsearchClient client;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    /** Cluster page: every event. namespace (optional) narrows it to one namespace. */
    public List<Map<String, Object>> getEvents(Scope scope, String st, String et, String namespace) throws IOException {
        return getEvents(scope, st, et, namespace, null);
    }

    /** Events about the given objects (null = no object filter). */
    public List<Map<String, Object>> getEvents(Scope scope, String st, String et, String namespace,
                                               List<Target> targets) throws IOException {
        if (targets != null && targets.isEmpty()) return List.of();

        Query base = tableQuery(scope, CommonUtils.parseInstant(st), CommonUtils.parseInstant(et),
                "kubernetes.event", null, null);
        Query namespaceFilter = namespace == null ? null : Query.of(q -> q.bool(b -> b
                .should(termsFilter(NAMESPACE, List.of(namespace)))
                .should(termsFilter("kubernetes.namespace", List.of(namespace)))
                .minimumShouldMatch("1")));
        Query nameFilter = targets == null ? null
                : termsFilter(NAME, targets.stream().map(Target::name).distinct().toList());
        Query kindFilter = targets == null ? null
                : termsFilter(KIND, targets.stream().map(Target::kind).distinct().toList());

        Query query = Query.of(q -> q.bool(b -> {
            b.filter(base);
            if (namespaceFilter != null) b.filter(namespaceFilter);
            if (nameFilter != null) b.filter(nameFilter);
            if (kindFilter != null) b.filter(kindFilter);
            return b;
        }));

        Set<Target> wanted = targets == null ? null : new HashSet<>(targets);
        Set<String> seen = new HashSet<>();
        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map<String, Object> doc : latestDocs(client, index, query, SIZE)) {
            String kind = str(path(doc, KIND));
            String name = str(path(doc, NAME));
            if (wanted != null && !wanted.contains(new Target(kind, name))) continue;   // kind and name matched separately

            String uid = str(path(doc, "kubernetes.event.metadata.uid"));
            if (uid != null && !seen.add(uid)) continue;   // an updated event is reported again: keep the newest

            Map<String, Object> row = new LinkedHashMap<>();
            Object last = path(doc, "kubernetes.event.timestamp.last_occurrence");
            row.put("timestamp", str(last != null ? last : path(doc, "@timestamp")));
            row.put("type", str(path(doc, "kubernetes.event.type")));
            row.put("reason", str(path(doc, "kubernetes.event.reason")));
            row.put("object", kind == null ? name : kind + "/" + name);
            row.put("namespace", str(path(doc, NAMESPACE)));
            row.put("message", str(path(doc, "kubernetes.event.message")));
            row.put("count", num(path(doc, "kubernetes.event.count")));
            row.put("firstSeen", str(path(doc, "kubernetes.event.timestamp.first_occurrence")));
            rows.add(row);
        }
        return rows;
    }
}