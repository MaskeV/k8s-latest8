package com.apmosys.kubernetes.repository;

import com.apmosys.kubernetes.entity.AlertTriggerDetails;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Collection;
import java.util.List;

public interface AlertTriggerDetailsRepository extends JpaRepository<AlertTriggerDetails, Long> {

    /** Trigger rows of these applications in the given alert state, e.g. "OPEN" (case-insensitive). */
    List<AlertTriggerDetails> findByApplicationIdInAndAlertStateIgnoreCase(Collection<Integer> applicationIds,
                                                                           String alertState);
}
