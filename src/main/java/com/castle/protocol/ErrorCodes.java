package com.castle.protocol;

/** The handful of Kafka error codes this broker can return so far. */
public final class ErrorCodes {

    public static final short NONE = 0;
    public static final short UNKNOWN_TOPIC_OR_PARTITION = 3;
    public static final short UNSUPPORTED_VERSION = 35;
    public static final short TOPIC_ALREADY_EXISTS = 36;
    public static final short INVALID_PARTITIONS = 37;
    public static final short INVALID_REPLICATION_FACTOR = 38;

    private ErrorCodes() {
    }
}
