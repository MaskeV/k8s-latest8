package com.apmosys.kubernetes.service.table;

import com.apmosys.kubernetes.util.Scope;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.PageResult;
import com.apmosys.kubernetes.util.Pagination;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;

import static com.apmosys.kubernetes.util.TableHelper.tableQuery;

@Service
@RequiredArgsConstructor
public class LogTableService {

    private static final int DEFAULT_SIZE = 100;
    private static final int MAX_SIZE = 1000;
    /** Elasticsearch rejects from + size above this (index.max_result_window default). */
    private static final int MAX_WINDOW = 10_000;

    private final ElasticsearchClient client;

    @Value("${elasticsearch.logindex}")
    private String index;

    /** Newest log lines first, for the whole selected time range. */
    public List<Map<String, Object>> getLogs(Scope scope, String st, String et, List<String> namespaces,
                                             List<String> pods, Integer size) throws IOException {
        return rows(search(scope, st, et, namespaces, pods, 0, limit(size), false));
    }

    /**
     * One page of the same list, cut by Elasticsearch itself (from / size). Only the newest 10,000 lines can be
     * paged; totalRows stops there too.
     */
    public PageResult<Map<String, Object>> getLogPage(Scope scope, String st, String et, List<String> namespaces,
                                                      List<String> pods, int page, Integer size) throws IOException {
        Pagination.checkPage(page);
        int limit = limit(size);
        long from = (page - 1L) * limit;
        // past the window: ask for no rows, only the total
        int offset = from < MAX_WINDOW ? (int) from : 0;
        int count = from < MAX_WINDOW ? Math.min(limit, MAX_WINDOW - offset) : 0;

        SearchResponse<Map> response = search(scope, st, et, namespaces, pods, offset, count, true);
        long total = response.hits().total() == null ? 0 : response.hits().total().value();
        return PageResult.of(rows(response), page, limit, Math.min(total, MAX_WINDOW));
    }

    private static int limit(Integer size) {
        return size == null || size < 1 ? DEFAULT_SIZE : Math.min(size, MAX_SIZE);
    }

    @SuppressWarnings("rawtypes")
    private SearchResponse<Map> search(Scope scope, String st, String et, List<String> namespaces, List<String> pods,
                                       int from, int size, boolean countTotal) throws IOException {
        Query query = tableQuery(scope, CommonUtils.parseInstant(st), CommonUtils.parseInstant(et),
                "kubernetes.container_logs", namespaces, pods);

        return client.search(s -> {
            s.index(index)
                    .query(query)
                    .from(from)
                    .size(size)
                    .sort(o -> o.field(f -> f.field("@timestamp").order(SortOrder.Desc)));
            if (countTotal) s.trackTotalHits(t -> t.count(MAX_WINDOW));
            return s;
        }, Map.class);
    }

    @SuppressWarnings("rawtypes")
    private List<Map<String, Object>> rows(SearchResponse<Map> response) {
        List<Map<String, Object>> rows = new ArrayList<>();
        for (Hit<Map> hit : response.hits().hits()) {
            Map<?, ?> source = hit.source();
            if (source == null) continue;

            Map<String, Object> row = new LinkedHashMap<>();
            row.put("timestamp", read(source, "@timestamp"));
            row.put("message", read(source, "message"));
            row.put("stream", read(source, "stream"));
            row.put("namespace", read(source, "kubernetes", "namespace"));
            row.put("pod", read(source, "kubernetes", "pod", "name"));
            row.put("container", read(source, "kubernetes", "container", "name"));
            rows.add(row);
        }
        return rows;
    }

    private Object read(Map<?, ?> source, String... path) {
        Object value = source;
        for (String key : path) {
            if (!(value instanceof Map<?, ?> map)) return null;
            value = map.get(key);
        }
        return value;
    }
}