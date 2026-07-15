package com.common.redission.lock.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties(prefix = "aws.redis")
public record ApiLockRedisProperties(
        String primary,
        String replica,
        int port,
        int database,
        @DefaultValue("true") boolean useSsl,
        String password
) {}