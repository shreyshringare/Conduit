package dev.conduit.protocol;

/**
 * WHY offset >= -1 (NOT >= 0):
 * -1 is the reserved sentinel for "produce failed" — errorMessage will be
 * non-null whenever offset is -1. Rejecting anything below -1 in the
 * compact constructor still fails fast on genuinely impossible values
 * (a corrupt decode, a caller passing a bogus negative offset) while
 * leaving the one meaningful sentinel value constructible.
 *
 * WHY NOT A SEPARATE ProduceError TYPE:
 * Splitting into ProduceResponse/ProduceError would mean FrameEncoder and
 * every consumer would need to handle two response shapes for one
 * request type. A nullable errorMessage field keeps "success" and
 * "failure" as one type with a boolean-ish discriminant (hasError()).
 */
public record ProduceResponse(long offset, String errorMessage) implements BrokerResponse {

    public ProduceResponse {
        if (offset < -1) {
            throw new IllegalArgumentException("offset must be >= -1");
        }
    }

    public boolean hasError() {
        return errorMessage != null;
    }
}
