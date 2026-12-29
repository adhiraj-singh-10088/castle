package com.castle.protocol;

import java.util.List;

/**
 * The API list castle advertises in ApiVersions — key, name, and the version window it speaks.
 *
 * <p>Every max version is one below the API's first flexible version, so the client negotiates
 * down to a non-flexible encoding where strings are int16-length and there are no tagged fields.
 * See PLAN.md's version-cap table for why each cap is what it is. The Week 5 rows added
 * LeaveGroup (0–3; flexible from v4, Reason arrives v5) and DescribeGroups (0–4; flexible
 * from v5) to the 13 planned APIs — the consumer's close path and
 * {@code kafka-consumer-groups.sh --describe} both require them.
 */
public final class SupportedApis {

    /** One entry of the ApiVersions response's api_keys array. */
    public record Api(short key, String name, short minVersion, short maxVersion) {
    }

    public static final List<Api> ALL = List.of(
            new Api((short) 0, "Produce", (short) 3, (short) 8),
            new Api((short) 1, "Fetch", (short) 4, (short) 11),
            new Api((short) 2, "ListOffsets", (short) 1, (short) 5),
            new Api((short) 3, "Metadata", (short) 0, (short) 8),
            new Api((short) 8, "OffsetCommit", (short) 2, (short) 7),
            new Api((short) 9, "OffsetFetch", (short) 1, (short) 5),
            new Api((short) 10, "FindCoordinator", (short) 0, (short) 2),
            new Api((short) 11, "JoinGroup", (short) 0, (short) 5),
            new Api((short) 12, "Heartbeat", (short) 0, (short) 3),
            new Api((short) 13, "LeaveGroup", (short) 0, (short) 3),
            new Api((short) 14, "SyncGroup", (short) 0, (short) 3),
            new Api((short) 15, "DescribeGroups", (short) 0, (short) 4),
            new Api((short) 18, "ApiVersions", (short) 0, (short) 2),
            new Api((short) 19, "CreateTopics", (short) 0, (short) 4),
            new Api((short) 22, "InitProducerId", (short) 0, (short) 1)
    );

    private SupportedApis() {
    }
}
