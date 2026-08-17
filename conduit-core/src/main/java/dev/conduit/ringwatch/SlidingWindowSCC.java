package dev.conduit.ringwatch;

import java.util.*;

/**
 * Iterative Tarjan's Strongly Connected Components on IncrementalGraph.
 *
 * WHY Tarjan's algorithm (not Kosaraju's):
 * Kosaraju's requires two full DFS passes and storing the reverse graph.
 * Tarjan's finds all SCCs in one DFS pass using a single stack — O(V+E) time
 * and O(V) extra space. For a real-time stream processor that runs on every
 * new transaction, the single-pass property matters.
 *
 * WHY iterative (not recursive):
 * Java's default thread stack is ~512KB. Tarjan's recursive DFS can reach
 * O(V) stack depth. With 10,000 merchants in the window, each frame holding
 * ~8 local variables (~64 bytes), that's 640KB — a stack overflow. The
 * work-stack Frame pattern replaces call frames with explicit heap objects:
 *
 *   Recursive:                Iterative equivalent:
 *   dfs(v) {                  stack.push(new Frame(v))
 *     for each w in adj(v):   while (!stack.isEmpty()) {
 *       if unvisited: dfs(w)    frame = stack.peek()
 *     updateLow(v)              if frame.hasNextNeighbour():
 *   }                             push(new Frame(nextNeighbour))
 *                               else:
 *                                 updateLow(frame.node)
 *                                 stack.pop()
 *
 * The Frame holds the state that would otherwise live on the call stack:
 *   - which node we're visiting
 *   - which neighbours remain to be explored (an iterator, not a list copy)
 *   - the node's low-link value
 *
 * WHY NOT concurrent SCC:
 * Tarjan's requires a consistent view of the graph (low-link updates assume
 * the adjacency list doesn't change mid-DFS). RingWatchConsumer serializes
 * calls to findRings() — one SCC run completes before the next edge is added.
 * Concurrent SCC algorithms (like those used in Spark/Flink) are far more
 * complex and not needed here.
 *
 * Algorithm summary (Tarjan's, 1972):
 *   1. DFS the graph. Assign each node an index (discovery order) and a
 *      low-link value (lowest index reachable from the subtree rooted at node).
 *   2. Maintain a stack of nodes "in progress" — nodes that have been visited
 *      but whose SCC is not yet determined.
 *   3. When we finish visiting a node v: if low[v] == index[v], v is the root
 *      of an SCC. Pop nodes from the stack until we pop v — those are the SCC.
 */
public class SlidingWindowSCC {

    private final IncrementalGraph graph;

    public SlidingWindowSCC(IncrementalGraph graph) {
        this.graph = graph;
    }

    /**
     * Frame holds the state for one DFS "call" in the iterative simulation.
     * Equivalent to one stack frame in the recursive version.
     */
    private static class Frame {
        final String node;
        final Iterator<String> neighbours;
        int low;       // low-link: smallest index reachable from this node's subtree

        Frame(String node, Iterator<String> neighbours, int index) {
            this.node = node;
            this.neighbours = neighbours;
            this.low = index;
        }
    }

    /**
     * Runs Tarjan's SCC on the current graph snapshot.
     * Returns all SCCs with 2 or more members (single nodes are never fraud rings).
     *
     * Time complexity: O(V + E) where V = nodes in window, E = live edges.
     * Space complexity: O(V) for index/lowLink maps + O(V) for the Tarjan stack.
     */
    public List<FraudRing> findRings() {
        Set<String> nodes = graph.nodes();
        Map<String, Integer> index   = new HashMap<>(nodes.size() * 2);
        Map<String, Integer> lowLink = new HashMap<>(nodes.size() * 2);
        Set<String> onStack = new HashSet<>();
        Deque<String> sccStack = new ArrayDeque<>();  // Tarjan's "S" stack
        List<FraudRing> rings = new ArrayList<>();
        int[] counter = {0};  // discovery-order index, boxed for lambda capture

        for (String startNode : nodes) {
            if (index.containsKey(startNode)) continue; // already visited
            runDFS(startNode, index, lowLink, onStack, sccStack, rings, counter);
        }

        return rings;
    }

    private void runDFS(
            String start,
            Map<String, Integer> index,
            Map<String, Integer> lowLink,
            Set<String> onStack,
            Deque<String> sccStack,
            List<FraudRing> rings,
            int[] counter
    ) {
        Deque<Frame> workStack = new ArrayDeque<>();

        // Initialize the start node
        int startIndex = counter[0]++;
        index.put(start, startIndex);
        lowLink.put(start, startIndex);
        onStack.add(start);
        sccStack.push(start);
        workStack.push(new Frame(start, graph.neighbours(start).iterator(), startIndex));

        while (!workStack.isEmpty()) {
            Frame frame = workStack.peek();

            if (frame.neighbours.hasNext()) {
                String w = frame.neighbours.next();

                if (!index.containsKey(w)) {
                    // w is unvisited — "recurse" into it
                    int wIndex = counter[0]++;
                    index.put(w, wIndex);
                    lowLink.put(w, wIndex);
                    onStack.add(w);
                    sccStack.push(w);
                    workStack.push(new Frame(w, graph.neighbours(w).iterator(), wIndex));
                } else if (onStack.contains(w)) {
                    // w is on the Tarjan stack — update low-link
                    frame.low = Math.min(frame.low, index.get(w));
                }
                // If w is visited but not on stack: cross edge, ignore for SCC

            } else {
                // Done with this node — pop and propagate low-link to parent
                workStack.pop();
                String v = frame.node;
                lowLink.put(v, frame.low);

                if (!workStack.isEmpty()) {
                    Frame parent = workStack.peek();
                    parent.low = Math.min(parent.low, frame.low);
                }

                // If low[v] == index[v], v is the root of an SCC — pop the SCC stack
                if (frame.low == index.get(v)) {
                    Set<String> scc = new HashSet<>();
                    String popped;
                    do {
                        popped = sccStack.pop();
                        onStack.remove(popped);
                        scc.add(popped);
                    } while (!popped.equals(v));

                    if (scc.size() >= 2) {
                        double flow = graph.totalRingFlow(scc);
                        rings.add(new FraudRing(scc, flow, System.currentTimeMillis()));
                    }
                }
            }
        }
    }
}
