package dev.conduit.protocol;

/**
 * WHY SEALED INTERFACE:
 * Mirrors BrokerMessage's closed-set design on the response side — any
 * exhaustive switch over BrokerResponse (FrameEncoder, and later
 * ConduitProducer/ConduitConsumer on the client) is compiler-checked.
 *
 * WHY NOT A SINGLE RESPONSE TYPE WITH AN ERROR FLAG:
 * A single generic "Response" record with nullable fields for every
 * possible response shape would let a decoder produce a ProduceResponse
 * with a populated payload field that means nothing. Three distinct
 * record shapes make the impossible states unrepresentable.
 */
public sealed interface BrokerResponse
    permits ProduceResponse, FetchResponse, RateLimitedResponse {
}
