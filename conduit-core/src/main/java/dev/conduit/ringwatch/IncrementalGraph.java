package dev.conduit.ringwatch;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe directed graph for the sliding-window transaction stream.
 *
 * WHY adjacency list (not matrix):
 * The merchant graph is sparse — most merchants transact with a small subset
 * of other merchants. An adjacency matrix would be N×N where N is total
 * merchants (potentially millions). An adjacency list uses space proportional
 * to edges, not nodes squared.
 *
 * WHY ConcurrentHashMap for the adjacency list:
 * RingWatchConsumer runs on one virtual thread (serial reads from one partition),
 * but the graph may be queried for SCC from a separate monitoring thread.
 * ConcurrentHashMap allows concurrent reads while the writer adds edges without
 * locking the entire structure.
 *
 * WHY sliding window (edge expiry):
 * Tarjan's SCC on a growing graph will eventually find rings between merchants
 * that transacted years apart — that's not a fraud ring, that's normal commerce.
 * The sliding window bounds the detection scope to recent activity (e.g., 24h).
 * Expired edges are pruned lazily on addEdge() to avoid a background thread.
 *
 * WHY NOT Neo4j or a dedicated graph DB:
 * For real-time ring detection on a bounded sliding window, the in-memory graph
 * is faster (no network round-trip, no query planner). The graph shrinks
 * naturally as old edges expire — steady-state memory is bounded by
 * (unique merchants in window) × (average edges per merchant × edgeWeight size).
 */
public class IncrementalGraph {

    private final long windowMs;

    // node → (neighbour → [timestamp of each edge in epoch ms])
    // Multiple edges between same pair are allowed (multiple transactions)
    private final ConcurrentHashMap<String, Map<String, List<Long>>> adj = new ConcurrentHashMap<>();
    // node → (neighbour → total flow amount within window)
    private final ConcurrentHashMap<String, Map<String, Double>> flows = new ConcurrentHashMap<>();

    public IncrementalGraph(long windowMs) {
        if (windowMs <= 0) throw new IllegalArgumentException("windowMs must be > 0");
        this.windowMs = windowMs;
    }

    /**
     * Adds a directed edge from → to with given amount and current timestamp.
     * Also prunes edges outside the sliding window on this call.
     */
    public void addEdge(String from, String to, double amount) {
        long now = System.currentTimeMillis();
        long cutoff = now - windowMs;

        // Record timestamp
        adj.computeIfAbsent(from, k -> new HashMap<>())
           .computeIfAbsent(to, k -> new ArrayList<>())
           .add(now);

        // Record flow
        flows.computeIfAbsent(from, k -> new HashMap<>())
             .merge(to, amount, Double::sum);

        // Lazy prune: remove expired timestamps for this specific edge
        List<Long> timestamps = adj.get(from).get(to);
        timestamps.removeIf(t -> t < cutoff);
        if (timestamps.isEmpty()) {
            adj.get(from).remove(to);
            flows.get(from).remove(to);
        }
    }

    /** Returns all current (non-expired) neighbours of node. */
    public Set<String> neighbours(String node) {
        long cutoff = System.currentTimeMillis() - windowMs;
        var edges = adj.get(node);
        if (edges == null) return Set.of();
        // Filter to only neighbours that still have at least one live edge
        Set<String> live = new HashSet<>();
        for (var entry : edges.entrySet()) {
            if (entry.getValue().stream().anyMatch(t -> t >= cutoff)) {
                live.add(entry.getKey());
            }
        }
        return live;
    }

    /** Returns all nodes that have at least one outgoing or incoming live edge. */
    public Set<String> nodes() {
        long cutoff = System.currentTimeMillis() - windowMs;
        Set<String> result = new HashSet<>();
        for (var fromEntry : adj.entrySet()) {
            for (var toEntry : fromEntry.getValue().entrySet()) {
                if (toEntry.getValue().stream().anyMatch(t -> t >= cutoff)) {
                    result.add(fromEntry.getKey());
                    result.add(toEntry.getKey());
                }
            }
        }
        return result;
    }

    /** Total flow on edge from → to within the window. */
    public double totalFlow(String from, String to) {
        var edgeFlows = flows.get(from);
        return edgeFlows == null ? 0.0 : edgeFlows.getOrDefault(to, 0.0);
    }

    /** Sum of all flow amounts for all edges within an SCC (ring). */
    public double totalRingFlow(Set<String> ring) {
        double total = 0.0;
        for (String from : ring) {
            for (String to : ring) {
                if (!from.equals(to)) {
                    total += totalFlow(from, to);
                }
            }
        }
        return total;
    }
}
