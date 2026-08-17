package dev.conduit.broker;

import dev.conduit.consumer.OffsetStore;
import dev.conduit.metrics.BrokerMetrics;
import dev.conduit.ratelimit.ConnectionRateLimits;
import dev.conduit.topic.PartitionAssignment;
import dev.conduit.topic.TopicManager;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.ServerSocketChannel;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.StructuredTaskScope;

/**
 * WHY virtual thread per connection (Executors.newVirtualThreadPerTaskExecutor):
 * Virtual threads (Project Loom, GA in Java 21) allow one thread per connection
 * without OS-thread overhead. Blocking I/O on a virtual thread yields the carrier
 * OS thread, so 10,000 concurrent connections consume 10,000 virtual threads but
 * only ~N_CPU carrier threads. Fixed/cached thread pools cap concurrency or leak
 * threads; virtual threads need neither bound.
 *
 * WHY StructuredTaskScope for lifecycle:
 * StructuredTaskScope (JEP 453, preview Java 21) enforces a structured
 * parent-child lifetime between the broker's main lifecycle and the accept loop.
 * The scope closes only when the forked accept-loop task ends, preventing resource
 * leaks if stop() is called while the loop is blocked in accept(). Manual
 * CompletableFuture chains provide no such structural guarantee.
 *
 * WHY ServerSocketChannel instead of ServerSocket:
 * ServerSocketChannel integrates with NIO's cancellation model — closing the
 * channel from stop() throws ClosedChannelException inside the blocking accept(),
 * providing a clean interrupt-free shutdown mechanism. Plain ServerSocket's close()
 * throws SocketException, which is less precise for this use case.
 */
public class Broker {

    private final BrokerConfig config;
    private final TopicManager topicManager;
    private final OffsetStore offsetStore;
    private final PartitionAssignment partitionAssignment;
    private final ExecutorService executor;
    private volatile ServerSocketChannel serverSocket;

    public Broker(BrokerConfig config) throws IOException {
        this.config = config;
        this.topicManager = new TopicManager(config.logDir(), config.maxSegmentBytes());
        this.offsetStore  = new OffsetStore(config.logDir() + "/offsets.rocksdb");
        this.partitionAssignment = new PartitionAssignment();
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    /**
     * Binds to the configured port and blocks in the accept loop.
     * Returns only when stop() is called (normal) or an unexpected error occurs.
     *
     * Structured lifetime: the StructuredTaskScope ensures the accept-loop
     * task is fully joined before this method returns.
     */
    public void start() throws IOException, InterruptedException {
        serverSocket = ServerSocketChannel.open();
        serverSocket.bind(new InetSocketAddress(config.port()));

        try (var scope = new StructuredTaskScope.ShutdownOnFailure()) {
            scope.fork(this::runAcceptLoop);
            scope.join();
            try {
                scope.throwIfFailed();
            } catch (ExecutionException e) {
                if (!serverSocket.isOpen()) {
                    // Normal shutdown: ClosedChannelException from stop().
                    return;
                }
                Throwable cause = e.getCause();
                throw (cause instanceof IOException ioe)
                    ? ioe
                    : new IOException("Broker accept loop failed unexpectedly", cause);
            }
        }
    }

    /** Wrapped Callable<Void> for use with StructuredTaskScope.fork(). */
    private Void runAcceptLoop() throws IOException {
        try {
            while (serverSocket.isOpen()) {
                var channel = serverSocket.accept();
                if (channel == null) continue; // non-blocking mode guard (harmless in blocking mode)
                var socket = channel.socket();
                var rateLimits = ConnectionRateLimits.from(config.rateLimitConfig());
                executor.submit(new BrokerConnectionHandler(
                    socket, topicManager, offsetStore, partitionAssignment, rateLimits
                ));
            }
        } catch (ClosedChannelException e) {
            // Normal: stop() closed the serverSocket. Exit cleanly.
        }
        return null;
    }

    /**
     * Closes the server socket (interrupting accept()), shuts down the
     * connection executor, and releases log/offset resources.
     */
    public void stop() throws IOException {
        if (serverSocket != null && serverSocket.isOpen()) {
            serverSocket.close(); // unblocks accept() with ClosedChannelException
        }
        executor.shutdown();
        topicManager.close();
        offsetStore.close();
    }

    public ClusterHealth health() {
        return new ClusterHealth(
            config.nodeId(),
            true,  // single-node is always the leader
            topicManager.topicCount(),
            (long) BrokerMetrics.MESSAGES_PRODUCED.get(),
            (long) BrokerMetrics.MESSAGES_FETCHED.get(),
            (long) BrokerMetrics.RATE_LIMITED_REQUESTS.get(),
            (int)  BrokerMetrics.ACTIVE_CONNECTIONS.get()
        );
    }
}
