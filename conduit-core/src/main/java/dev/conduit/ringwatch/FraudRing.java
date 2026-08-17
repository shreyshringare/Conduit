package dev.conduit.ringwatch;

import java.util.Set;

/**
 * A strongly connected component in the merchant transaction graph.
 *
 * WHY "fraud ring" = SCC:
 * In a directed graph where nodes are merchants/cards and edges are transactions
 * between them, a Strongly Connected Component (SCC) means every node in the
 * group can reach every other node through directed paths. For payments, this
 * means a cycle of merchants are sending money to each other — a classic
 * pattern in money laundering (A pays B, B pays C, C pays A in a loop).
 * SCCs with 3+ participants and high total flow are flagged as fraud rings.
 *
 * WHY threshold 3+ members:
 * Two merchants cycling money between themselves is common (e.g., both pay each
 * other for services). Three or more creates a cycle that's much harder to
 * explain as normal commerce.
 */
public record FraudRing(Set<String> members, double totalFlow, long detectedAtMs) {
    public FraudRing {
        if (members == null || members.size() < 2)
            throw new IllegalArgumentException("A fraud ring must have at least 2 members");
        members = Set.copyOf(members);
    }

    public int size() { return members.size(); }
}
