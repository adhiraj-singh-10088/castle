package com.castle.broker;

/**
 * What a produce request produced: the response bytes, nothing on the wire (acks=0),
 * or a response that is still waiting on durability (acks=-1).
 */
public sealed interface ProduceReply {

    /** The response body is ready; the server writes it immediately. */
    record Answer(byte[] body) implements ProduceReply {
    }

    /** acks=0: the batch is accepted and no response exists on the wire. */
    record Silent() implements ProduceReply {
    }

    /** acks=-1: the body is built when the batch becomes durable or the request times out. */
    record Delayed(DelayedResponse response) implements ProduceReply {
    }
}
