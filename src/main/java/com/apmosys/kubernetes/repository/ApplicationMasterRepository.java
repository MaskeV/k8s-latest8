package com.apmosys.kubernetes.repository;

import com.apmosys.kubernetes.entity.ApplicationMaster;
import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Collection;
import java.util.List;

public interface ApplicationMasterRepository extends JpaRepository<ApplicationMaster, Integer> {

    /** All applications with their nodes loaded in the same read (no lazy loading outside a transaction). */
    @Override
    @EntityGraph(attributePaths = "nodes")
    List<ApplicationMaster> findAll();

    /** Applications by name (derived query, no query text). */
    List<ApplicationMaster> findByApplicationNameIn(Collection<String> applicationNames);
}
