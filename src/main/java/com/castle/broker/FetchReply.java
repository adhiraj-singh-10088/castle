package com.castle.broker;

import com.castle.protocol.ResponseBody;

/**
 * What a fetch request produced: the response body now, or a response still waiting
 * for enough data (the request's {@code min_bytes} / {@code max_wait_ms} pair).
 */
public sealed interface FetchReply {

    /** The response body is ready; the server writes it immediately. */
    record Answer(ResponseBody body) implements FetchReply {
    }

    /** Not enough data yet: the body is built when data arrives or the deadline passes. */
    record Delayed(DelayedResponse response) implements FetchReply {
    }
}
