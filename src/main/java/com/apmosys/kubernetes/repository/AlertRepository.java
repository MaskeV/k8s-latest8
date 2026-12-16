package com.apmosys.kubernetes.repository;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import jakarta.persistence.Tuple;
import org.springframework.stereotype.Repository;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Repository
public class AlertRepository {

    @PersistenceContext
    private EntityManager entityManager;


    public Map<String, Long> getOpenAlertCounts(Collection<String> clusterNames) {
        if (clusterNames == null || clusterNames.isEmpty()) {
            return new HashMap<>();
        }

        String jpql = "SELECT am.applicationName AS clusterName, COUNT(ald) AS openCount "
                + "FROM AlertLifecycleDetails ald "
                + "JOIN ApplicationMaster am ON am.appID = ald.applicationId "
                + "WHERE am.applicationName IN :clusterNames "
                + "AND am.applicationType = 'AKS' "
                + "AND UPPER(ald.alertState) = 'OPEN' "
                + "GROUP BY am.applicationName";

        List<Tuple> rows = entityManager.createQuery(jpql, Tuple.class)
                .setParameter("clusterNames", clusterNames)
                .getResultList();

        Map<String, Long> result = new HashMap<>();
        for (Tuple t : rows) {
            result.put((String) t.get("clusterName"), ((Number) t.get("openCount")).longValue());
        }
        return result;
    }

    /**
     * Open alerts per cluster grouped by severity (alert_trigger_details.threshold_type), in ONE query.
     * Result: cluster name -> {critical, warning, normal, total}. A cluster without open alerts is not in the result,
     * so the caller reads it with getOrDefault(name, Map.of()).
     *
     * An alert (alert_id) can have several trigger rows (for example a Warning first, then a Critical).
     * It is counted once, at the highest severity it reached: Critical > Warning > Normal.
     * Rows with an unknown threshold_type are not counted.
     */
    public Map<String, Map<String, Long>> getOpenAlertSeverityCounts(Collection<String> clusterNames) {
        if (clusterNames == null || clusterNames.isEmpty()) {
            return new HashMap<>();
        }
        String jpql = "SELECT am.applicationName AS clusterName, atd.alertId AS alertId, atd.id AS rowId, "
                + "atd.thresholdType AS thresholdType "
                + "FROM AlertTriggerDetails atd "
                + "JOIN ApplicationMaster am ON am.appID = atd.applicationId "
                + "WHERE am.applicationName IN :clusterNames "
                + "AND am.applicationType = 'AKS' "
                + "AND UPPER(atd.alertState) = 'OPEN'";
        List<Tuple> rows = entityManager.createQuery(jpql, Tuple.class)
                .setParameter("clusterNames", clusterNames)
                .getResultList();

        // cluster -> alert key -> highest severity rank (3 = Critical, 2 = Warning, 1 = Normal)
        Map<String, Map<String, Integer>> worst = new HashMap<>();
        for (Tuple t : rows) {
            int rank = severityRank((String) t.get("thresholdType"));
            if (rank == 0) {
                continue;
            }
            Number alertId = (Number) t.get("alertId");
            String key = alertId != null ? "alert-" + alertId : "row-" + ((Number) t.get("rowId")).longValue();
            worst.computeIfAbsent((String) t.get("clusterName"), k -> new HashMap<>()).merge(key, rank, Math::max);
        }

        Map<String, Map<String, Long>> result = new HashMap<>();
        worst.forEach((cluster, alerts) -> {
            long critical = alerts.values().stream().filter(r -> r == 3).count();
            long warning = alerts.values().stream().filter(r -> r == 2).count();
            long normal = alerts.values().stream().filter(r -> r == 1).count();
            Map<String, Long> counts = new LinkedHashMap<>();
            counts.put("critical", critical);
            counts.put("warning", warning);
            counts.put("normal", normal);
            counts.put("total", critical + warning + normal);
            result.put(cluster, counts);
        });
        return result;
    }

    private static int severityRank(String thresholdType) {
        if (thresholdType == null) {
            return 0;
        }
        return switch (thresholdType.trim().toLowerCase()) {
            case "critical" -> 3;
            case "warning" -> 2;
            case "normal" -> 1;
            default -> 0;
        };
    }
}