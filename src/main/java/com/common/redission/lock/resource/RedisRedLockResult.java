package com.common.redission.lock.resource;

public record RedisRedLockResult(
        boolean lockValid,
        String lockUniqueId
) {
    public static RedisRedLockResult fail(String lockUniqueId) {
        return new RedisRedLockResult(false, lockUniqueId);
    }
}
