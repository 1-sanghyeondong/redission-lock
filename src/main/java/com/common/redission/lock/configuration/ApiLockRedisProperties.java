package com.common.redission.lock.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "aws.redis")
public record ApiLockRedisProperties(
        String primary,
        String replica,
        int port,
        int database
) {}