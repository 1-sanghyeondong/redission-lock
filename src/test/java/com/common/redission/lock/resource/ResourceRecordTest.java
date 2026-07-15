package com.common.redission.lock.resource;

import com.common.redission.lock.aspect.annotation.ApiLock;
import com.common.redission.lock.aspect.annotation.FallbackPolicy;
import com.common.redission.lock.configuration.RedisUserSecret;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.annotation.Annotation;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

public class ResourceRecordTest {

    @Test
    @DisplayName("ApiLock 어노테이션의 기본 설정값이 제대로 매핑되는지 검증")
    void testApiLockPropertiesDefaultValueMapping() {
        ApiLock mockAnnotation = new ApiLock() {
            @Override
            public Class<? extends Annotation> annotationType() {
                return ApiLock.class;
            }

            @Override
            public int timeoutInMillis() {
                return 120000;
            }

            @Override
            public int retry() {
                return 3;
            }

            @Override
            public boolean autoRelease() {
                return true;
            }

            @Override
            public String customLockKeyPrefix() {
                return "";
            }

            @Override
            public FallbackPolicy fallbackPolicy() {
                return FallbackPolicy.BYPASS;
            }
        };

        ApiLockProperties properties = ApiLockProperties.of(mockAnnotation);

        assertThat(properties.timeoutInMillis()).isEqualTo(120000);
        assertThat(properties.retry()).isEqualTo(3);
        assertThat(properties.autoRelease()).isTrue();
        assertThat(properties.customLockKeyPrefix()).isEqualTo("");
    }

    @Test
    @DisplayName("ApiLock 어노테이션의 지정값이 설정 객체에 제대로 매핑되는지 검증")
    void testApiLockPropertiesCustomValueMapping() {
        ApiLock mockAnnotation = new ApiLock() {
            @Override
            public Class<? extends Annotation> annotationType() {
                return ApiLock.class;
            }

            @Override
            public int timeoutInMillis() {
                return 5000;
            }

            @Override
            public int retry() {
                return 10;
            }

            @Override
            public boolean autoRelease() {
                return false;
            }

            @Override
            public String customLockKeyPrefix() {
                return "CUSTOM_TEST";
            }

            @Override
            public FallbackPolicy fallbackPolicy() {
                return FallbackPolicy.FAIL_FAST;
            }
        };

        ApiLockProperties properties = ApiLockProperties.of(mockAnnotation);

        assertThat(properties.timeoutInMillis()).isEqualTo(5000);
        assertThat(properties.retry()).isEqualTo(10);
        assertThat(properties.autoRelease()).isFalse();
        assertThat(properties.customLockKeyPrefix()).isEqualTo("CUSTOM_TEST");
    }

    @Test
    @DisplayName("ApiLockProperties record 객체의 동등성 검증")
    void testApiLockPropertiesEqualsAndHashCode() {
        ApiLockProperties prop1 = new ApiLockProperties(1000, 2, true, "prefix");
        ApiLockProperties prop2 = new ApiLockProperties(1000, 2, true, "prefix");
        ApiLockProperties prop3 = new ApiLockProperties(2000, 2, true, "prefix");

        assertThat(prop1).isEqualTo(prop2);
        assertThat(prop1.hashCode()).isEqualTo(prop2.hashCode());
        assertThat(prop1).isNotEqualTo(prop3);
    }

    @Test
    @DisplayName("실패 결과 팩토리 메서드의 락 유효 상태 검증")
    void testRedisRedLockResultFailFactory() {
        RedisRedLockResult result = RedisRedLockResult.fail("unique-fail-id");

        assertThat(result.lockValid()).isFalse();
        assertThat(result.lockUniqueId()).isEqualTo("unique-fail-id");
    }

    @Test
    @DisplayName("락 획득 성공 결과 객체의 필드값 설정 검증")
    void testRedisRedLockResultSuccessMapping() {
        RedisRedLockResult result = new RedisRedLockResult(true, "unique-success-id");

        assertThat(result.lockValid()).isTrue();
        assertThat(result.lockUniqueId()).isEqualTo("unique-success-id");
    }

    @Test
    @DisplayName("ApiLockResult record 필드 접근자 검증")
    void testApiLockResultAccessors() {
        RedisRedLockResult innerResult = new RedisRedLockResult(true, "id-1");
        ApiLockResult result = new ApiLockResult("key-1", innerResult);

        assertThat(result.lockKey()).isEqualTo("key-1");
        assertThat(result.redisRedLockResult()).isEqualTo(innerResult);
    }

    @Test
    @DisplayName("RedisUserSecret record 필드 접근자 검증")
    void testRedisUserSecretAccessors() {
        RedisUserSecret secret = new RedisUserSecret("myUser", "myToken");

        assertThat(secret.user()).isEqualTo("myUser");
        assertThat(secret.authToken()).isEqualTo("myToken");
    }
}
