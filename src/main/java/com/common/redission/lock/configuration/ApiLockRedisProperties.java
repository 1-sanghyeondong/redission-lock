package com.common.redission.lock.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "spring.data.redis")
public record ApiLockRedisProperties(
        String host,
        int port,
        String password
) {
}