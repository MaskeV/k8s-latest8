package com.apmosys.kubernetes.service;

import com.apmosys.kubernetes.entity.AlertTriggerDetails;
import com.apmosys.kubernetes.entity.ApplicationMaster;
import com.apmosys.kubernetes.repository.AlertTriggerDetailsRepository;
import com.apmosys.kubernetes.repository.ApplicationMasterRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.*;

@Service
@RequiredArgsConstructor
public class AlertTriggerService {

    private final AlertTriggerDetailsRepository triggerRepository;
    private final ApplicationMasterRepository applicationRepository;

    /**
     * Open alerts per cluster grouped by severity (alert_trigger_details.threshold_type).
     * Result: cluster name -> {critical, warning, normal, total}. A cluster without open alerts is not in the
     * result, so the caller reads it with getOrDefault(name, Map.of()).
     *
     * An alert (alert_id) can have several trigger rows (for example a Warning first, then a Critical).
     * It is counted once, at the highest severity it reached: Critical > Warning > Normal.
     * Rows with an unknown threshold_type are not counted.
     */
    public Map<String, Map<String, Long>> getOpenAlertSeverityCounts(Collection<String> clusterNames) {
        if (clusterNames == null || clusterNames.isEmpty()) {
            return new HashMap<>();
        }

        // cluster name -> application id (several applications may share a name)
        Map<Integer, String> nameByAppId = new HashMap<>();
        for (ApplicationMaster app : applicationRepository.findByApplicationNameIn(clusterNames)) {
            nameByAppId.put(app.getAppID(), app.getApplicationName());
        }
        if (nameByAppId.isEmpty()) {
            return new HashMap<>();
        }

        List<AlertTriggerDetails> rows =
                triggerRepository.findByApplicationIdInAndAlertStateIgnoreCase(nameByAppId.keySet(), "OPEN");

        // cluster -> alert key -> highest severity rank (3 = Critical, 2 = Warning, 1 = Normal)
        Map<String, Map<String, Integer>> worst = new HashMap<>();
        for (AlertTriggerDetails row : rows) {
            int rank = severityRank(row.getThresholdType());
            String cluster = nameByAppId.get(row.getApplicationId());
            if (rank == 0 || cluster == null) {
                continue;
            }
            String key = row.getAlertId() != null ? "alert-" + row.getAlertId() : "row-" + row.getId();
            worst.computeIfAbsent(cluster, k -> new HashMap<>()).merge(key, rank, Math::max);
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
