package com.common.redission.lock.resource;

public record ApiLockResult(String lockKey, RedisRedLockResult redisRedLockResult) {
}