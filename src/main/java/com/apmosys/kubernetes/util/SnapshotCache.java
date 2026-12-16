package com.apmosys.kubernetes.util;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Short-lived cache for the BASE queries (pods, containers, node states, services, PVCs, workload owners).
 *
 * A page opens many APIs at the same moment (count, table, chart, top lists ...) and every one of them used to
 * run the same Elasticsearch queries again. With this cache the first request runs the query, the parallel
 * ones wait for that result (single flight) and later ones reuse it until the TTL ends.
 *
 * - The key contains scope + st + et + filters, so different pages / time ranges never share a result.
 * - Callers get a COPY of every row, so code that adds fields to a row cannot change what others read.
 * - The loader runs outside any cache lock, so a loader may call another cached method (getPods -> getContainers).
 * - TTL is k8s.cache.ttl-seconds (default 20). Metricbeat reports every 10-60 s, so nothing real is lost.
 */
@Component
public class SnapshotCache {

    @FunctionalInterface
    public interface Loader<T> {
        T load() throws IOException;
    }

    private static final long WAIT_SECONDS = 60;

    private final Cache<String, CompletableFuture<Object>> cache;

    public SnapshotCache(@Value("${k8s.cache.ttl-seconds:20}") long ttlSeconds) {
        this.cache = Caffeine.newBuilder()
                .expireAfterWrite(Duration.ofSeconds(Math.max(1, ttlSeconds)))
                .maximumSize(2000)
                .build();
    }

    public static String key(String kind, Scope scope, String st, String et, List<String> namespaces, List<String> pods) {
        return kind + '|' + scope + '|' + st + '|' + et + '|' + namespaces + '|' + pods;
    }

    public List<Map<String, Object>> rows(String key, Loader<List<Map<String, Object>>> loader) throws IOException {
        List<Map<String, Object>> shared = get(key, loader);
        List<Map<String, Object>> copy = new ArrayList<>(shared.size());
        for (Map<String, Object> row : shared) copy.add(new LinkedHashMap<>(row));
        return copy;
    }

    public Map<String, String> map(String key, Loader<Map<String, String>> loader) throws IOException {
        return new HashMap<>(get(key, loader));
    }

    @SuppressWarnings("unchecked")
    private <T> T get(String key, Loader<T> loader) throws IOException {
        CompletableFuture<Object> mine = new CompletableFuture<>();
        CompletableFuture<Object> existing = cache.asMap().putIfAbsent(key, mine);
        if (existing != null) {
            return (T) await(existing);
        }
        try {
            T value = loader.load();
            mine.complete(value);
            return value;
        } catch (Throwable t) {
            cache.invalidate(key);              // a failed query is never kept
            mine.completeExceptionally(t);
            throw t;
        }
    }

    private static Object await(CompletableFuture<Object> future) throws IOException {
        try {
            return future.get(WAIT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for a shared query", e);
        } catch (TimeoutException e) {
            throw new IOException("Timed out waiting for a shared query", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof IOException io) throw io;
            if (cause instanceof RuntimeException re) throw re;
            throw new IOException(cause);
        }
    }
}