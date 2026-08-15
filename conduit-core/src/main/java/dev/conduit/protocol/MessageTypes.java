package dev.conduit.protocol;

public final class MessageTypes {

    private MessageTypes() {
    }

    public static final short PRODUCE_REQUEST = 1;
    public static final short FETCH_REQUEST = 2;
    public static final short OFFSET_COMMIT_REQUEST = 3;
    public static final short OFFSET_FETCH_REQUEST = 4;
    public static final short JOIN_GROUP_REQUEST = 5;
    public static final short HEARTBEAT_REQUEST = 6;
    public static final short LEAVE_GROUP_REQUEST = 7;
    public static final short TOPIC_CREATE_REQUEST = 8;
    public static final short PRODUCE_RESPONSE = 9;
    public static final short FETCH_RESPONSE = 10;
    public static final short RATE_LIMITED_RESPONSE = 11;
}
