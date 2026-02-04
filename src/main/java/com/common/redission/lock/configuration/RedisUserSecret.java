package com.common.redission.lock.configuration;

public record RedisUserSecret(
        String user,
        String authToken
) {}