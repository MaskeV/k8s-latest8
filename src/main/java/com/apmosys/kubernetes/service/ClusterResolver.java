package com.apmosys.kubernetes.service;

import com.apmosys.kubernetes.entity.ApplicationMaster;
import com.apmosys.kubernetes.entity.NodeMetadata;
import com.apmosys.kubernetes.util.Scope;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import lombok.RequiredArgsConstructor;
import org.hibernate.Session;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.*;


@Service
@RequiredArgsConstructor
public class ClusterResolver {

    private static final long TTL_MS = 60_000;
    private static final String SQL =
            "SELECT a.application_name, n.nodename, n.hostname "
                    + "FROM application_master a JOIN NodeMetadata n ON n.app_id = a.app_id "
                    + "WHERE a.application_type = 'AKS' AND a.is_active = 'Y' "
                    + "ORDER BY a.application_name, n.nodename";

    private record NodeRef(String nodeName, String hostName) {
    }

    /**
     * One application (cluster) as registered in application_master, with its registered nodes.
     * An application with no nodes is still returned, with empty lists.
     */
    public record ClusterApp(int appId, String name, String type, List<String> hosts, int nodeCount) {
    }

    private final JdbcTemplate jdbc;

    @PersistenceContext
    private EntityManager entityManager;

    private volatile Map<String, List<NodeRef>> cache = Map.of();
    private volatile long loadedAt = 0;

    /** Scope of a cluster page: host.name is one of the cluster's host names. */
    public Scope cluster(String cluster) {
        List<NodeRef> nodes = load().get(cluster);
        if (nodes == null || nodes.isEmpty()) {
            throw new IllegalArgumentException("Unknown cluster or cluster without nodes: " + cluster);
        }
        return new Scope(nodes.stream().map(NodeRef::hostName).filter(Objects::nonNull).distinct().toList(), null);
    }

    /** Scope of a node page: kubernetes.node.name, plus the node's host names for documents without a node field. */
    public Scope node(String node) {
        List<String> hosts = load().values().stream().flatMap(List::stream)
                .filter(n -> node.equals(n.nodeName()) && n.hostName() != null)
                .map(NodeRef::hostName).distinct().toList();
        return new Scope(hosts.isEmpty() ? null : hosts, node);
    }

    /** Cluster scope of the cluster a node belongs to (for data a cluster collects once, such as events). */
    public Scope clusterOfNode(String node) {
        for (Map.Entry<String, List<NodeRef>> cluster : load().entrySet()) {
            if (cluster.getValue().stream().anyMatch(n -> node.equals(n.nodeName()))) {
                return cluster(cluster.getKey());
            }
        }
        throw new IllegalArgumentException("Unknown node: " + node);
    }

    /**
     * The applications with these ids, each with its registered nodes, whether or not it has nodes.
     * Loaded with Hibernate by primary key (Session.byMultipleIds): no SQL or JPQL text. Ids that do
     * not exist are skipped. The nodes are read inside the transaction because they are a lazy
     * collection.
     */
    @Transactional(readOnly = true)
    public List<ClusterApp> applications(Collection<Integer> appIds) {
        if (appIds == null || appIds.isEmpty()) {
            return List.of();
        }
        Session session = entityManager.unwrap(Session.class);
        List<ApplicationMaster> loaded = session.byMultipleIds(ApplicationMaster.class)
                .multiLoad(new ArrayList<>(new LinkedHashSet<>(appIds)));

        List<ClusterApp> result = new ArrayList<>();
        for (ApplicationMaster app : loaded) {
            if (app == null) {
                continue;
            }
            List<NodeMetadata> nodes = app.getNodes() == null ? List.of() : app.getNodes();
            List<String> hosts = nodes.stream().map(NodeMetadata::getHostName)
                    .filter(h -> h != null && !h.isBlank()).distinct().toList();
            result.add(new ClusterApp(app.getAppID(), app.getApplicationName(), app.getApplicationType(),
                    hosts, nodes.size()));
        }
        return result;
    }

    /** For the cluster dropdown: cluster name -> [{nodeName, hostName}]. Clusters without nodes are left out. */
    public Map<String, List<Map<String, Object>>> structure() {
        Map<String, List<Map<String, Object>>> result = new LinkedHashMap<>();
        load().forEach((cluster, nodes) -> {
            List<Map<String, Object>> list = new ArrayList<>();
            for (NodeRef n : nodes) {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("nodeName", n.nodeName());
                row.put("hostName", n.hostName());
                list.add(row);
            }
            result.put(cluster, list);
        });
        return result;
    }

    private Map<String, List<NodeRef>> load() {
        if (!cache.isEmpty() && System.currentTimeMillis() - loadedAt < TTL_MS) {
            return cache;
        }
        synchronized (this) {
            if (cache.isEmpty() || System.currentTimeMillis() - loadedAt >= TTL_MS) {
                Map<String, List<NodeRef>> loaded = new LinkedHashMap<>();
                jdbc.query(SQL, rs -> {
                    loaded.computeIfAbsent(rs.getString("application_name"), k -> new ArrayList<>())
                            .add(new NodeRef(rs.getString("nodename"), rs.getString("hostname")));
                });
                cache = loaded;
                loadedAt = System.currentTimeMillis();
            }
            return cache;
        }
    }
}