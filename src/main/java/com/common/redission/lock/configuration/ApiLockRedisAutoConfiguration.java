package com.common.redission.lock.configuration;

import com.common.redission.lock.aspect.GlobalApiLockableAspect;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.ClientOptions;
import io.lettuce.core.ReadFrom;
import io.lettuce.core.SocketOptions;
import io.lettuce.core.TimeoutOptions;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.resource.DefaultClientResources;
import io.lettuce.core.resource.Delay;
import io.lettuce.core.resource.DirContextDnsResolver;
import lombok.extern.slf4j.Slf4j;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.connection.RedisStaticMasterReplicaConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.GenericJackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Slf4j
@AutoConfiguration
@EnableConfigurationProperties(ApiLockRedisProperties.class)
public class ApiLockRedisAutoConfiguration {

    @Value("${aws.secrets-manager.secret-id.redis-auth-token}")
    private String redisAuthTokenSecretId;

    @Bean("apiLockSecretsManagerClient")
    @ConditionalOnMissingBean(name = "apiLockSecretsManagerClient")
    public SecretsManagerClient secretsManagerClient() {
        try {
            return SecretsManagerClient.builder().region(Region.AP_NORTHEAST_2).build();
        } catch (Exception e) {
            log.warn("Failed to initialize AWS SecretsManagerClient. Secrets Manager won't be accessible.", e);
            return null;
        }
    }

    @Bean
    @ConditionalOnMissingBean
    public RedisUserSecret apiLockRedisSecret(
            ApiLockRedisProperties properties,
            @Qualifier("apiLockSecretsManagerClient") SecretsManagerClient secretsManagerClient,
            ObjectMapper objectMapper
    ) {
        if (properties.password() != null && !properties.password().isBlank()) {
            log.info("Redis password is directly configured. Bypassing AWS Secrets Manager.");
            return new RedisUserSecret(null, properties.password());
        }

        if (redisAuthTokenSecretId == null || redisAuthTokenSecretId.isBlank()) {
            log.info("No Redis password or AWS Secret ID configured. Using empty password.");
            return new RedisUserSecret(null, "");
        }

        if (secretsManagerClient == null) {
            log.warn("SecretsManagerClient is null, but Secret ID is configured. Failed to fetch token. Using empty password.");
            return new RedisUserSecret(null, "");
        }

        try {
            String secretString = secretsManagerClient
                    .getSecretValue(GetSecretValueRequest.builder().secretId(redisAuthTokenSecretId).build())
                    .secretString();

            if (secretString.trim().startsWith("{")) {
                Map<String, String> map = objectMapper.readValue(secretString, new TypeReference<Map<String, String>>() {
                });
                String token = map.getOrDefault("auth_token", map.values().iterator().next());
                return new RedisUserSecret(null, token);
            }

            return new RedisUserSecret(null, secretString);
        } catch (Exception e) {
            log.error("Failed to fetch Redis secret from AWS Secrets Manager", e);
            throw new RuntimeException("Redis Auth Token Fetch Failed", e);
        }
    }

    protected Config buildRedissonConfig(ApiLockRedisProperties properties, RedisUserSecret redisUserSecret) {
        Config config = new Config();

        boolean isSingle = properties.replica() == null || properties.replica().isBlank() || properties.primary().equals(properties.replica());
        String protocol = properties.useSsl() ? "rediss://" : "redis://";

        if (isSingle) {
            var singleConfig = config.useSingleServer()
                    .setAddress(protocol + properties.primary() + ":" + properties.port())
                    .setDatabase(properties.database())
                    .setConnectTimeout(1000)
                    .setTimeout(1000);

            if (null != redisUserSecret.authToken() && !redisUserSecret.authToken().isBlank()) {
                singleConfig.setPassword(redisUserSecret.authToken());
            }
        } else {
            var masterSlaveConfig = config.useMasterSlaveServers()
                    .setMasterAddress(protocol + properties.primary() + ":" + properties.port())
                    .addSlaveAddress(protocol + properties.replica() + ":" + properties.port())
                    .setDatabase(properties.database())
                    .setConnectTimeout(1000)
                    .setTimeout(1000);

            if (redisUserSecret.authToken() != null && !redisUserSecret.authToken().isBlank()) {
                masterSlaveConfig.setPassword(redisUserSecret.authToken());
            }
        }

        return config;
    }

    @Bean(name = "apiLockRedissonClient", destroyMethod = "shutdown")
    @ConditionalOnMissingBean(name = "apiLockRedissonClient")
    public RedissonClient apiLockRedissonClient(
            ApiLockRedisProperties properties,
            RedisUserSecret redisUserSecret
    ) {
        Config config = buildRedissonConfig(properties, redisUserSecret);
        return Redisson.create(config);
    }

    @Bean(name = "apiLockConnectionFactory")
    @ConditionalOnMissingBean(name = "apiLockConnectionFactory")
    public LettuceConnectionFactory apiLockConnectionFactory(
            ApiLockRedisProperties properties,
            RedisUserSecret redisUserSecret
    ) {
        RedisStaticMasterReplicaConfiguration config = new RedisStaticMasterReplicaConfiguration(
                properties.primary(),
                properties.port()
        );
        config.addNode(properties.replica(), properties.port());
        config.setDatabase(properties.database());
        config.setPassword(redisUserSecret.authToken());

        ClientResources clientResources = DefaultClientResources.builder()
                .dnsResolver(new DirContextDnsResolver())
                .reconnectDelay(Delay.fullJitter(
                        Duration.ofMillis(500),
                        Duration.ofSeconds(10),
                        500, TimeUnit.MILLISECONDS))
                .build();

        LettuceClientConfiguration.LettuceClientConfigurationBuilder clientConfigBuilder = LettuceClientConfiguration.builder()
                .clientResources(clientResources)
                .clientOptions(ClientOptions.builder()
                        .socketOptions(SocketOptions.builder()
                                .connectTimeout(Duration.ofSeconds(1))
                                .build())
                        .timeoutOptions(TimeoutOptions.builder()
                                .fixedTimeout(Duration.ofSeconds(3))
                                .build())
                        .build())
                .readFrom(ReadFrom.MASTER)
                .commandTimeout(Duration.ofSeconds(3))
                .shutdownTimeout(Duration.ofSeconds(2));

        if (properties.useSsl()) {
            clientConfigBuilder.useSsl();
        }

        return new LettuceConnectionFactory(config, clientConfigBuilder.build());
    }

    @Bean(name = "apiLockRedisTemplate")
    @ConditionalOnMissingBean(name = "apiLockRedisTemplate")
    public RedisTemplate<String, Object> apiLockRedisTemplate(
            @Qualifier("apiLockConnectionFactory") LettuceConnectionFactory apiLockConnectionFactory
    ) {
        RedisTemplate<String, Object> template = new RedisTemplate<>();
        template.setConnectionFactory(apiLockConnectionFactory);

        template.setKeySerializer(new StringRedisSerializer());
        template.setValueSerializer(new GenericJackson2JsonRedisSerializer());

        return template;
    }

    @Bean
    @ConditionalOnMissingBean
    public GlobalApiLockableAspect globalApiLockableAspect(
            @Qualifier("apiLockRedissonClient") RedissonClient redissonClient,
            @Value("${spring.application.name:application}") String applicationName
    ) {
        return new GlobalApiLockableAspect(redissonClient, applicationName);
    }
}