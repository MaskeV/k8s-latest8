package com.apmosys.kubernetes.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;

import java.util.List;
import jakarta.persistence.CascadeType;
import jakarta.persistence.OneToMany;
import com.fasterxml.jackson.annotation.JsonManagedReference;

@Entity
@Table(name = "application_master")
public class ApplicationMaster {

    @OneToMany(mappedBy = "application", cascade = CascadeType.ALL)
    @JsonManagedReference
    private List<NodeMetadata> nodes;

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name="app_id")
    private int appID;

    @Column(name="application_name")
    private String applicationName;

    @Column(name="application_type")
    private String applicationType;

    @Column(name="created_on")
    private String createdOn;

    @Column(name="updated_on")
    private String updatedOn;

    @Column(name="created_by")
    private int createdBy;

    @Column(name="updated_by")
    private int updatedBy;

    @Transient
    private String createdByUserName;

    public ApplicationMaster(){

    }

    public String getApplicationType() {
        return applicationType;
    }

    public void setApplicationType(String applicationType) {
        this.applicationType = applicationType;
    }

    public int getAppID() {
        return appID;
    }

    public void setAppID(int appID) {
        this.appID = appID;
    }

    public String getApplicationName() {
        return applicationName;
    }

    public void setApplicationName(String applicationName) {
        this.applicationName = applicationName;
    }

    public String getCreatedOn() {
        return createdOn;
    }

    public void setCreatedOn(String createdOn) {
        this.createdOn = createdOn;
    }

    public String getUpdatedOn() {
        return updatedOn;
    }

    public void setUpdatedOn(String updatedOn) {
        this.updatedOn = updatedOn;
    }

    public int getCreatedBy() {
        return createdBy;
    }

    public void setCreatedBy(int createdBy) {
        this.createdBy = createdBy;
    }

    public int getUpdatedBy() {
        return updatedBy;
    }

    public void setUpdatedBy(int updatedBy) {
        this.updatedBy = updatedBy;
    }

    public String getCreatedByUserName() {
        return createdByUserName;
    }

    public void setCreatedByUserName(String createdByUserName) {
        this.createdByUserName = createdByUserName;
    }

    @Override
    public String toString() {
        return "ApplicationMaster [appID=" + appID + ", applicationName=" + applicationName + ", createdOn=" + createdOn
                + ", updatedOn=" + updatedOn + ", createdBy=" + createdBy + ", updatedBy=" + updatedBy
                + ", createdByUserName=" + createdByUserName + "]";
    }



    public List<NodeMetadata> getNodes() {
        return nodes;
    }

    public void setNodes(List<NodeMetadata> nodes) {
        this.nodes = nodes;
    }
}