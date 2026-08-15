package dev.conduit.protocol;

import java.util.Arrays;
import java.util.Objects;

/**
 * WHY DEFENSIVE COPY ON payload:
 * Task 2's review caught the same shape of bug on ProduceRequest.payload —
 * a byte[] record field is mutable through both the constructor argument
 * and the generated accessor unless explicitly cloned on both sides.
 * Cloning on write and on read here closes that hole before it ships,
 * rather than after a reviewer finds it a second time.
 *
 * WHY CUSTOM equals/hashCode:
 * Same reason as ProduceRequest — the record-generated equals() would
 * compare payload by reference, breaking the round-trip codec test's
 * equality assertion on decoded vs. original responses.
 */
public record FetchResponse(long offset, byte[] payload, String errorMessage)
    implements BrokerResponse {

    public FetchResponse {
        if (offset < -1) {
            throw new IllegalArgumentException("offset must be >= -1");
        }
        payload = payload == null ? new byte[0] : payload.clone();
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }

    public boolean hasError() {
        return errorMessage != null;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof FetchResponse other)) return false;
        return offset == other.offset
            && Arrays.equals(payload, other.payload)
            && Objects.equals(errorMessage, other.errorMessage);
    }

    @Override
    public int hashCode() {
        return Objects.hash(offset, Arrays.hashCode(payload), errorMessage);
    }
}
