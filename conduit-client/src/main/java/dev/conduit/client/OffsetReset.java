package dev.conduit.client;

/**
 * WHY enum not boolean:
 * EARLIEST and LATEST are semantically named reset policies. A boolean
 * "fromBeginning" would be confusing for callers reading code; this enum
 * reads naturally: autoOffsetReset = OffsetReset.EARLIEST.
 */
public enum OffsetReset {
    /**
     * Start consuming from offset 0 when no committed offset exists for this group.
     * Suitable for new consumer groups that need all historical messages.
     */
    EARLIEST,

    /**
     * Start consuming from the end of the log when no committed offset exists.
     * Suitable for consumers that only care about new messages produced after startup.
     */
    LATEST
}
