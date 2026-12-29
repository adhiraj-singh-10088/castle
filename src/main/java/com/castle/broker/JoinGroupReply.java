package com.castle.broker;

import com.castle.protocol.ResponseBody;

/**
 * What a JoinGroup request produced: the response body now (single-member joins,
 * errors, and the last member to arrive in a rebalance), or a response waiting for
 * the rest of the group to rejoin.
 */
public sealed interface JoinGroupReply {

    /** The response body is ready; the server writes it immediately. */
    record Answer(ResponseBody body) implements JoinGroupReply {
    }

    /** The rebalance is still waiting for other members; the body is built when it completes or times out. */
    record Delayed(DelayedResponse response) implements JoinGroupReply {
    }
}
