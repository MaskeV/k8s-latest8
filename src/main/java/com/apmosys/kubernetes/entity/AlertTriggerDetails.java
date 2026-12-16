package com.apmosys.kubernetes.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.sql.Timestamp;


@Entity
@Table(name = "alert_trigger_details")
public class AlertTriggerDetails {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "id")
    private Long id;

    @Column(name = "application_id")
    private Integer applicationId;

    @Column(name = "alert_id")
    private Integer alertId;

    @Column(name = "threshold_type")
    private String thresholdType;

    @Column(name = "alert_state")
    private String alertState;

    @Column(name = "health_rule_name")
    private String healthRuleName;

    @Column(name = "module_threshold_name")
    private String moduleThresholdName;

    @Column(name = "createdon")
    private Timestamp createdon;

    public Long getId() { return id; }
    public Integer getApplicationId() { return applicationId; }
    public Integer getAlertId() { return alertId; }
    public String getThresholdType() { return thresholdType; }
    public String getAlertState() { return alertState; }
    public String getHealthRuleName() { return healthRuleName; }
    public String getModuleThresholdName() { return moduleThresholdName; }
    public Timestamp getCreatedon() { return createdon; }
}