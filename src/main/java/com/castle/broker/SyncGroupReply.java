package com.castle.broker;

import com.castle.protocol.ResponseBody;

/**
 * What a SyncGroup request produced: the response body now (the leader's own
 * assignment, a stable re-sync, or an error), or a follower waiting for the leader
 * to send the assignment map.
 */
public sealed interface SyncGroupReply {

    /** The response body is ready; the server writes it immediately. */
    record Answer(ResponseBody body) implements SyncGroupReply {
    }

    /** A follower waiting for the leader's assignment; resolved when it arrives or times out. */
    record Delayed(DelayedResponse response) implements SyncGroupReply {
    }
}
