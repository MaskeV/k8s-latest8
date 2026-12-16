package com.apmosys.kubernetes.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;

import com.fasterxml.jackson.annotation.JsonBackReference;

import lombok.Data;

@Entity
@Table(name = "NodeMetadata")
@Data
public class NodeMetadata {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Integer id;

    @Column(name = "nodename", nullable = false)
    private String nodeName;

    @Column(name = "hostname")
    private String hostName;

    @ManyToOne
    @JoinColumn(name = "app_id")
    @JsonBackReference
    private ApplicationMaster application;
}
