package com.common.redission.lock.configuration;

import com.common.redission.lock.aspect.GlobalApiLockableAspect;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.GenericJackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;

@AutoConfiguration
@EnableConfigurationProperties(ApiLockRedisProperties.class)
public class ApiLockRedisAutoConfiguration {

    @Bean(name = "apiLockConnectionFactory")
    @ConditionalOnMissingBean(name = "apiLockConnectionFactory")
    public LettuceConnectionFactory apiLockConnectionFactory(ApiLockRedisProperties properties) {
        var config = new RedisStandaloneConfiguration(properties.host(), properties.port());
        if (properties.password() != null) config.setPassword(properties.password());
        return new LettuceConnectionFactory(config);
    }

    @Bean(name = "apiLockRedisTemplate")
    @ConditionalOnMissingBean(name = "apiLockRedisTemplate")
    public RedisTemplate<String, Object> apiLockRedisTemplate(
            @Qualifier("apiLockConnectionFactory") LettuceConnectionFactory connectionFactory) {
        var template = new RedisTemplate<String, Object>();
        template.setConnectionFactory(connectionFactory);
        template.setKeySerializer(new StringRedisSerializer());
        template.setValueSerializer(new GenericJackson2JsonRedisSerializer());
        return template;
    }

    @Bean
    @ConditionalOnMissingBean
    public GlobalApiLockableAspect globalApiLockableAspect(
            @Qualifier("apiLockRedisTemplate") RedisTemplate<String, Object> apiLockRedisTemplate) {
        return new GlobalApiLockableAspect(apiLockRedisTemplate);
    }
}