package com.common.redission.lock.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.redisson.config.Config;
import org.springframework.test.util.ReflectionTestUtils;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueResponse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ApiLockRedisAutoConfigurationTest {

    private ApiLockRedisAutoConfiguration autoConfiguration;
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        autoConfiguration = new ApiLockRedisAutoConfiguration();
        objectMapper = new ObjectMapper();
    }

    @Test
    @DisplayName("직접 비밀번호 설정 시 AWS Secrets Manager 호출을 스킵하는지 검증")
    void testPasswordDirectlyConfiguredBypassesSecretsManager() {
        ApiLockRedisProperties properties = new ApiLockRedisProperties(
                "localhost", "localhost", 6379, 0, true, "directPassword"
        );
        SecretsManagerClient secretsClient = mock(SecretsManagerClient.class);

        RedisUserSecret secret = autoConfiguration.apiLockRedisSecret(properties, secretsClient, objectMapper);

        assertThat(secret.authToken()).isEqualTo("directPassword");
        Mockito.verifyNoInteractions(secretsClient);
    }

    @Test
    @DisplayName("secretId가 비어있고 password 설정도 없으면 빈 비밀번호 생성 검증")
    void testEmptySecretIdAndNoPasswordReturnsEmpty() {
        ApiLockRedisProperties properties = new ApiLockRedisProperties(
                "localhost", "localhost", 6379, 0, true, null
        );
        SecretsManagerClient secretsClient = mock(SecretsManagerClient.class);
        ReflectionTestUtils.setField(autoConfiguration, "redisAuthTokenSecretId", "");

        RedisUserSecret secret = autoConfiguration.apiLockRedisSecret(properties, secretsClient, objectMapper);

        assertThat(secret.authToken()).isEqualTo("");
        Mockito.verifyNoInteractions(secretsClient);
    }

    @Test
    @DisplayName("SecretsManagerClient가 null이면 빈 비밀번호 생성 검증")
    void testNullSecretsManagerClientReturnsEmpty() {
        ApiLockRedisProperties properties = new ApiLockRedisProperties(
                "localhost", "localhost", 6379, 0, true, null
        );
        ReflectionTestUtils.setField(autoConfiguration, "redisAuthTokenSecretId", "my-secret-id");

        RedisUserSecret secret = autoConfiguration.apiLockRedisSecret(properties, null, objectMapper);

        assertThat(secret.authToken()).isEqualTo("");
    }

    @Test
    @DisplayName("JSON 형식의 secretString 값에서 auth_token 키를 추출하는지 검증")
    void testSecretStringJsonFormatAuthTokenParsing() {
        ApiLockRedisProperties properties = new ApiLockRedisProperties(
                "localhost", "localhost", 6379, 0, true, null
        );
        ReflectionTestUtils.setField(autoConfiguration, "redisAuthTokenSecretId", "my-secret-id");
        SecretsManagerClient secretsClient = mock(SecretsManagerClient.class);

        GetSecretValueResponse response = GetSecretValueResponse.builder()
                .secretString("{\"auth_token\":\"parsedTokenVal\"}")
                .build();
        when(secretsClient.getSecretValue(any(GetSecretValueRequest.class))).thenReturn(response);

        RedisUserSecret secret = autoConfiguration.apiLockRedisSecret(properties, secretsClient, objectMapper);

        assertThat(secret.authToken()).isEqualTo("parsedTokenVal");
    }

    @Test
    @DisplayName("secretString이 JSON 형식이 아닐 경우 그대로 사용하는지 검증")
    void testSecretStringPlainTextUsedAsIs() {
        ApiLockRedisProperties properties = new ApiLockRedisProperties(
                "localhost", "localhost", 6379, 0, true, null
        );
        ReflectionTestUtils.setField(autoConfiguration, "redisAuthTokenSecretId", "my-secret-id");
        SecretsManagerClient secretsClient = mock(SecretsManagerClient.class);

        GetSecretValueResponse response = GetSecretValueResponse.builder()
                .secretString("plainTokenValue123")
                .build();
        when(secretsClient.getSecretValue(any(GetSecretValueRequest.class))).thenReturn(response);

        RedisUserSecret secret = autoConfiguration.apiLockRedisSecret(properties, secretsClient, objectMapper);

        assertThat(secret.authToken()).isEqualTo("plainTokenValue123");
    }

    @Test
    @DisplayName("Secrets Manager 호출 도중 예외 발생 시 RuntimeException 예외 전파 검증")
    void testSecretsManagerExceptionPropagated() {
        ApiLockRedisProperties properties = new ApiLockRedisProperties(
                "localhost", "localhost", 6379, 0, true, null
        );
        ReflectionTestUtils.setField(autoConfiguration, "redisAuthTokenSecretId", "my-secret-id");
        SecretsManagerClient secretsClient = mock(SecretsManagerClient.class);

        when(secretsClient.getSecretValue(any(GetSecretValueRequest.class)))
                .thenThrow(new RuntimeException("aws internal error"));

        assertThatThrownBy(() -> autoConfiguration.apiLockRedisSecret(properties, secretsClient, objectMapper))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Redis Auth Token Fetch Failed");
    }

    @Test
    @DisplayName("replica 설정이 없는 경우 SingleServer 구성 검증")
    void testReplicaNullReturnsSingleServerConfig() {
        ApiLockRedisProperties properties = new ApiLockRedisProperties(
                "localhost", null, 6379, 1, true, null
        );
        RedisUserSecret secret = new RedisUserSecret(null, "pwd");

        Config config = autoConfiguration.buildRedissonConfig(properties, secret);

        assertThat(config.isClusterConfig()).isFalse();
        assertThat(config.useSingleServer().getAddress()).isEqualTo("rediss://localhost:6379");
        assertThat(config.useSingleServer().getPassword()).isEqualTo("pwd");
    }

    @Test
    @DisplayName("replica 설정이 빈 문자열인 경우 SingleServer 구성 검증")
    void testReplicaEmptyReturnsSingleServerConfig() {
        ApiLockRedisProperties properties = new ApiLockRedisProperties(
                "localhost", "", 6379, 1, true, null
        );
        RedisUserSecret secret = new RedisUserSecret(null, "pwd");

        Config config = autoConfiguration.buildRedissonConfig(properties, secret);

        assertThat(config.useSingleServer().getAddress()).isEqualTo("rediss://localhost:6379");
    }

    @Test
    @DisplayName("primary와 replica 설정값이 같으면 SingleServer 구성 검증")
    void testPrimaryEqualsReplicaReturnsSingleServerConfig() {
        ApiLockRedisProperties properties = new ApiLockRedisProperties(
                "localhost", "localhost", 6379, 1, false, null
        );
        RedisUserSecret secret = new RedisUserSecret(null, null);

        Config config = autoConfiguration.buildRedissonConfig(properties, secret);

        assertThat(config.useSingleServer().getAddress()).isEqualTo("redis://localhost:6379");
    }

    @Test
    @DisplayName("primary와 replica 설정값이 다른 경우 MasterSlave 구성 검증")
    void testPrimaryNotEqualsReplicaReturnsMasterSlaveConfig() {
        ApiLockRedisProperties properties = new ApiLockRedisProperties(
                "masterHost", "replicaHost", 6379, 3, false, null
        );
        RedisUserSecret secret = new RedisUserSecret(null, "myAuthToken");

        Config config = autoConfiguration.buildRedissonConfig(properties, secret);

        assertThat(config.useMasterSlaveServers().getMasterAddress()).isEqualTo("redis://masterHost:6379");
        assertThat(config.useMasterSlaveServers().getSlaveAddresses()).containsExactly("redis://replicaHost:6379");
        assertThat(config.useMasterSlaveServers().getPassword()).isEqualTo("myAuthToken");
    }
}
