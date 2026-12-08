package com.runweave.common.redis;

import com.runweave.common.domain.JobPriority;

public final class RedisKeys {

    private RedisKeys() {}

    public static String readyQueue(JobPriority priority) {
        return "runweave:queue:ready:" + priority.name();
    }

    public static final String QUEUED_SET = "runweave:queue:queued_set";
    public static final String DELAYED_QUEUE = "runweave:queue:delayed";
    public static final String LEASES = "runweave:leases";
    public static final String SCHEDULER_LEADER_LOCK = "runweave:lock:scheduler:leader";

    public static String workerHeartbeat(String workerId) {
        return "runweave:worker:heartbeat:" + workerId;
    }

    public static String rateLimit(String bucket, String identifier) {
        return "runweave:ratelimit:" + bucket + ":" + identifier;
    }
}
