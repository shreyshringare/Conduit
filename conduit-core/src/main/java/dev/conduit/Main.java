package dev.conduit;

import dev.conduit.broker.Broker;
import dev.conduit.broker.BrokerConfig;
import dev.conduit.ratelimit.RateLimitConfig;

/**
 * WHY manual arg parsing (no framework):
 * Main is a thin entry point. Adding a CLI framework dependency for
 * --node-id/--port/--metrics-port would violate the approved dependency
 * list in CLAUDE.md. A linear switch over args[] is sufficient, readable,
 * and adds zero compile-time overhead.
 *
 * WHY virtual-thread shutdown hook:
 * The shutdown hook must be kept alive until broker.stop() completes.
 * Using Thread.ofVirtual().unstarted() gives the hook a named virtual
 * thread without consuming an OS thread while the hook is registered but
 * not yet running.
 */
public class Main {

    public static void main(String[] args) throws Exception {
        String nodeId    = "broker-1";
        int port         = 9092;
        int metricsPort  = 8080;

        for (int i = 0; i < args.length - 1; i++) {
            switch (args[i]) {
                case "--node-id"      -> nodeId     = args[++i];
                case "--port"         -> port        = Integer.parseInt(args[++i]);
                case "--metrics-port" -> metricsPort = Integer.parseInt(args[++i]);
                default               -> { /* ignore unknown flags */ }
            }
        }

        var config = new BrokerConfig(
            nodeId, port, metricsPort,
            "data", 64 * 1024 * 1024,
            RateLimitConfig.defaults()
        );

        var broker = new Broker(config);
        Runtime.getRuntime().addShutdownHook(
            Thread.ofVirtual().name("broker-shutdown").unstarted(() -> {
                try { broker.stop(); } catch (Exception ignored) {}
            })
        );
        broker.start();
    }
}
