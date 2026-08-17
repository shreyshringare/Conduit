package dev.conduit.metrics;

import io.prometheus.client.Counter;
import io.prometheus.client.Gauge;

/**
 * WHY Prometheus static counters:
 * Prometheus uses a pull model — the HTTP scrape endpoint reads these
 * registered counters. Static fields mean one global registry per JVM
 * process, which is the standard simpleclient pattern. Counter is correct
 * for monotonically increasing events; Gauge for current active connections
 * which can decrease.
 *
 * WHY try-catch on registration:
 * In test environments, multiple test classes share the same JVM and default
 * registry. Re-registering the same metric name throws IllegalArgumentException.
 * We catch this and fall back to an unregistered (but functional) Counter so
 * tests do not fail on metric setup and counters remain usable.
 *
 * WHY NOT a separate CollectorRegistry per test:
 * That would require plumbing the registry through every call site. The static
 * singleton pattern matches how Prometheus simpleclient is designed to be used
 * in production; the fallback makes it test-safe without changing the API.
 */
public class BrokerMetrics {

    public static final Counter MESSAGES_PRODUCED = buildCounter(
        "messages_produced_total", "Total messages produced");

    public static final Counter MESSAGES_FETCHED = buildCounter(
        "messages_fetched_total", "Total messages fetched");

    public static final Counter RATE_LIMITED_REQUESTS = buildCounter(
        "rate_limited_requests_total", "Total requests rejected by rate limiter");

    public static final Gauge ACTIVE_CONNECTIONS = buildGauge(
        "active_connections", "Currently active TCP connections");

    private BrokerMetrics() {}

    private static Counter buildCounter(String name, String help) {
        try {
            return Counter.build().name(name).help(help).register();
        } catch (IllegalArgumentException e) {
            // Already registered in this JVM (e.g., multiple test runs) — return unregistered instance.
            return Counter.build().name(name).help(help).create();
        }
    }

    private static Gauge buildGauge(String name, String help) {
        try {
            return Gauge.build().name(name).help(help).register();
        } catch (IllegalArgumentException e) {
            // Already registered in this JVM (e.g., multiple test runs) — return unregistered instance.
            return Gauge.build().name(name).help(help).create();
        }
    }
}
