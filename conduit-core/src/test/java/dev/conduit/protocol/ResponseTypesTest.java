package dev.conduit.protocol;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ResponseTypesTest {

    @Test
    void produceResponseRejectsOffsetBelowNegativeOne() {
        assertThatThrownBy(() -> new ProduceResponse(-2, null))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void produceResponseHasErrorReflectsErrorMessage() {
        assertThat(new ProduceResponse(5, null).hasError()).isFalse();
        assertThat(new ProduceResponse(-1, "boom").hasError()).isTrue();
    }

    @Test
    void fetchResponseEqualsComparesPayloadByValue() {
        FetchResponse a = new FetchResponse(0, new byte[]{1, 2, 3}, null);
        FetchResponse b = new FetchResponse(0, new byte[]{1, 2, 3}, null);
        assertThat(a).isEqualTo(b);
        assertThat(a.hashCode()).isEqualTo(b.hashCode());
    }

    @Test
    void rateLimitedResponseRejectsNonPositiveRetry() {
        assertThatThrownBy(() -> new RateLimitedResponse(0))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void fetchResponseIsNotAffectedByMutatingSourceArrayAfterConstruction() {
        byte[] source = {1, 2, 3};
        FetchResponse response = new FetchResponse(0, source, null);

        source[0] = 99;

        assertThat(response.payload()).containsExactly((byte) 1, (byte) 2, (byte) 3);
    }

    @Test
    void fetchResponsePayloadAccessorReturnsFreshCopyEachCall() {
        FetchResponse response = new FetchResponse(0, new byte[]{1, 2, 3}, null);

        byte[] firstCall = response.payload();
        firstCall[0] = 99;

        assertThat(response.payload()).containsExactly((byte) 1, (byte) 2, (byte) 3);
    }

    @Test
    void fetchResponseTreatsNullPayloadAsEmpty() {
        FetchResponse response = new FetchResponse(-1, null, "not found");
        assertThat(response.payload()).isEmpty();
    }
}
