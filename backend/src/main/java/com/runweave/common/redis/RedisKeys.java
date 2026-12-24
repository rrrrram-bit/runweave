package com.runweave.common.redis;

public final class RedisKeys {

    private RedisKeys() {}

    public static final String LEASES = "runweave:leases";
    public static final String WORKER_WAKEUP_CHANNEL = "runweave:wakeup:workers";

    public static String workerHeartbeat(String workerId) {
        return "runweave:worker:heartbeat:" + workerId;
    }

    public static String rateLimit(String bucket, String identifier) {
        return "runweave:ratelimit:" + bucket + ":" + identifier;
    }
}
