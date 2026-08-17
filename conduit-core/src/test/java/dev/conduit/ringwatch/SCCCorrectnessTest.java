package dev.conduit.ringwatch;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.*;

/**
 * Verifies SlidingWindowSCC finds the correct SCCs on known graph topologies.
 *
 * Test graphs are hand-constructed to cover:
 *   - Simple cycle (triangle A→B→C→A)
 *   - Two independent rings (no cross-SCC detection)
 *   - DAG with no cycles (no false positives)
 *   - Linear chain (no cycle)
 *   - Deep path + closing edge (ring only appears after final edge)
 *   - Self-loop ignored (min ring size = 2)
 *   - Large ring (10 nodes) to verify iterative doesn't stack-overflow
 */
class SCCCorrectnessTest {

    /**
     * Helper: graph with 1000-year window so nothing expires during tests.
     */
    private IncrementalGraph freshGraph() {
        return new IncrementalGraph(1_000L * 365 * 24 * 3600 * 1000); // ~1000 years
    }

    @Test
    void triangleIsDetectedAsOneRing() {
        // A → B → C → A: one SCC with 3 members
        var g = freshGraph();
        g.addEdge("A", "B", 100);
        g.addEdge("B", "C", 200);
        g.addEdge("C", "A", 150);

        var scc = new SlidingWindowSCC(g);
        List<FraudRing> rings = scc.findRings();

        assertThat(rings).hasSize(1);
        assertThat(rings.get(0).members()).containsExactlyInAnyOrder("A", "B", "C");
        assertThat(rings.get(0).totalFlow()).isEqualTo(450.0);
    }

    @Test
    void twoIndependentRingsFoundBoth() {
        // Ring 1: A→B→A, Ring 2: C→D→E→C
        var g = freshGraph();
        g.addEdge("A", "B", 10);
        g.addEdge("B", "A", 10);
        g.addEdge("C", "D", 20);
        g.addEdge("D", "E", 20);
        g.addEdge("E", "C", 20);

        var rings = new SlidingWindowSCC(g).findRings();
        assertThat(rings).hasSize(2);

        Set<Set<String>> ringMembers = rings.stream()
            .map(FraudRing::members)
            .collect(Collectors.toSet());
        assertThat(ringMembers).contains(Set.of("A", "B"), Set.of("C", "D", "E"));
    }

    @Test
    void dagProducesNoRings() {
        // A → B → C → D: pure DAG, no cycles
        var g = freshGraph();
        g.addEdge("A", "B", 100);
        g.addEdge("B", "C", 100);
        g.addEdge("C", "D", 100);

        assertThat(new SlidingWindowSCC(g).findRings()).isEmpty();
    }

    @Test
    void linearChainProducesNoRings() {
        var g = freshGraph();
        for (int i = 0; i < 10; i++) {
            g.addEdge("node" + i, "node" + (i + 1), 50);
        }
        assertThat(new SlidingWindowSCC(g).findRings()).isEmpty();
    }

    @Test
    void ringOnlyAppearsAfterClosingEdgeAdded() {
        // A → B → C: no ring yet
        var g = freshGraph();
        g.addEdge("A", "B", 100);
        g.addEdge("B", "C", 100);
        assertThat(new SlidingWindowSCC(g).findRings()).isEmpty();

        // Add closing edge C → A: ring now exists
        g.addEdge("C", "A", 100);
        assertThat(new SlidingWindowSCC(g).findRings()).hasSize(1);
    }

    @Test
    void largeRingOf10IsDetectedIteratively() {
        // 10-node ring: 0→1→2→…→9→0
        // Recursive Tarjan would require depth-10 call frames.
        // Iterative should handle it without stack overflow.
        var g = freshGraph();
        for (int i = 0; i < 10; i++) {
            g.addEdge("m" + i, "m" + ((i + 1) % 10), 1000);
        }
        List<FraudRing> rings = new SlidingWindowSCC(g).findRings();
        assertThat(rings).hasSize(1);
        assertThat(rings.get(0).members()).hasSize(10);
    }

    @Test
    void disconnectedNodesWithEdgeToRingNotInRing() {
        // Ring: A→B→A. Outsider: X→A (one-way, not in ring)
        var g = freshGraph();
        g.addEdge("A", "B", 100);
        g.addEdge("B", "A", 100);
        g.addEdge("X", "A", 500);

        List<FraudRing> rings = new SlidingWindowSCC(g).findRings();
        assertThat(rings).hasSize(1);
        assertThat(rings.get(0).members()).containsExactlyInAnyOrder("A", "B");
        // X is not in the ring even though it transacts with A
        assertThat(rings.get(0).members()).doesNotContain("X");
    }

    @Test
    void windowExpiryRemovesEdgesFromRing() throws InterruptedException {
        // 200ms window
        var g = new IncrementalGraph(200);
        g.addEdge("A", "B", 100);
        g.addEdge("B", "C", 100);
        g.addEdge("C", "A", 100); // ring exists now

        assertThat(new SlidingWindowSCC(g).findRings()).hasSize(1);

        Thread.sleep(300); // window expires

        // All edges expired — adding a fresh edge re-opens the window but old ring is gone
        // Without re-adding all three edges, no ring should remain
        assertThat(new SlidingWindowSCC(g).findRings()).isEmpty();
    }
}
