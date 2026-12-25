package com.castle.protocol;

/**
 * Shared response-body preludes, so handlers stop hand-rolling the common parts.
 *
 * <p>The recurring shape across response schemas is a version-guarded field: a
 * field that exists only from version N on, always at the same position (the
 * prelude), always the same value in castle (throttle_time_ms = 0 — this broker
 * never throttles). Writing it inline means every handler re-states the version
 * guard; missing one shifts every later field and the body silently misparses.
 *
 * <p>One response breaks the prelude pattern: Produce's {@code throttle_time_ms}
 * comes AFTER the responses array. The helper only writes the field where it is
 * called, so the Produce handler calls it last.
 */
public final class Responses {

    private Responses() {
    }

    /**
     * Writes {@code throttle_time_ms} (always 0) when the response version
     * carries it — from {@code fromVersion} on. Returns the writer for chaining.
     *
     * <p>Per-API thresholds: ApiVersions 1, Metadata 3, CreateTopics 2. These are
     * the version at which {@code throttle_time_ms} entered each response schema,
     * not a policy — see each API's JSON schema in Kafka's message directory.
     */
    public static ByteWriter throttleTime(ByteWriter w, short version, int fromVersion) {
        if (version >= fromVersion) {
            w.int32(0);
        }
        return w;
    }
}
