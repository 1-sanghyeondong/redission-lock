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
    public SecretsManagerClient secretsManagerClient() {
        return SecretsManagerClient.builder().region(Region.AP_NORTHEAST_2).build();
    }

    @Bean
    @ConditionalOnMissingBean
    public RedisUserSecret apiLockRedisSecret(
            @Qualifier("apiLockSecretsManagerClient") SecretsManagerClient secretsManagerClient,
            ObjectMapper objectMapper
    ) {
        try {
            String secretString = secretsManagerClient
                    .getSecretValue(GetSecretValueRequest.builder().secretId(redisAuthTokenSecretId).build())
                    .secretString();

            if (secretString.trim().startsWith("{")) {
                Map<String, String> map = objectMapper.readValue(secretString, new TypeReference<Map<String, String>>() {});
                String token = map.getOrDefault("auth_token", map.values().iterator().next());
                return new RedisUserSecret(null, token);
            }

            return new RedisUserSecret(null, secretString);
        } catch (Exception e) {
            log.error("Failed to fetch Redis secret from AWS Secrets Manager", e);
            throw new RuntimeException("Redis Auth Token Fetch Failed", e);
        }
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

        LettuceClientConfiguration clientConfig = LettuceClientConfiguration.builder()
                .clientResources(clientResources)
                .clientOptions(ClientOptions.builder()
                        .socketOptions(SocketOptions.builder()
                                .connectTimeout(Duration.ofSeconds(1))
                                .build())
                        .timeoutOptions(TimeoutOptions.builder()
                                .fixedTimeout(Duration.ofSeconds(3))
                                .build())
                        .build())
                .readFrom(ReadFrom.MASTER) // 분산 락은 반드시 Master 에서만 수행
                .commandTimeout(Duration.ofSeconds(3))
                .shutdownTimeout(Duration.ofSeconds(2))
                .useSsl()
                .build();

        return new LettuceConnectionFactory(config, clientConfig);
    }

    @Bean(name = "apiLockRedisTemplate")
    @ConditionalOnMissingBean(name = "apiLockRedisTemplate")
    public RedisTemplate<String, Object> apiLockRedisTemplate(@Qualifier("apiLockConnectionFactory") LettuceConnectionFactory apiLockConnectionFactory) {
        RedisTemplate<String, Object> template = new RedisTemplate<>();
        template.setConnectionFactory(apiLockConnectionFactory);

        template.setKeySerializer(new StringRedisSerializer());
        template.setValueSerializer(new GenericJackson2JsonRedisSerializer());

        return template;
    }

    @Bean
    @ConditionalOnMissingBean
    public GlobalApiLockableAspect globalApiLockableAspect(
            @Qualifier("apiLockRedisTemplate") RedisTemplate<String, Object> redisTemplate,
            @Value("${spring.application.name:application}") String applicationName
    ) {
        return new GlobalApiLockableAspect(redisTemplate, applicationName);
    }
}