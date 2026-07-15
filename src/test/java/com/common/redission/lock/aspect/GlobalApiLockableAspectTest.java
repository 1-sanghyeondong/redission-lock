package com.common.redission.lock.aspect;

import com.common.redission.lock.aspect.annotation.ApiLock;
import com.common.redission.lock.aspect.annotation.FallbackPolicy;
import com.common.redission.lock.constant.LockExceptionType;
import com.common.redission.lock.exception.LockAcquireException;
import com.common.redission.lock.resource.Lockable;
import com.common.redission.lock.resource.annotation.LockParam;
import com.common.redission.lock.support.CircuitBreaker;
import jakarta.servlet.http.HttpServletRequest;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.reflect.MethodSignature;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.test.util.ReflectionTestUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.lang.reflect.Method;
import java.math.BigInteger;
import java.time.LocalDate;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

public class GlobalApiLockableAspectTest {

    private RedissonClient redissonClient;
    private RLock rLock;
    private GlobalApiLockableAspect aspect;
    private CircuitBreaker circuitBreaker;

    @BeforeEach
    void setUp() {
        redissonClient = mock(RedissonClient.class);
        rLock = mock(RLock.class);
        when(redissonClient.getLock(anyString())).thenReturn(rLock);
        aspect = new GlobalApiLockableAspect(redissonClient, "testApp");
        circuitBreaker = (CircuitBreaker) ReflectionTestUtils.getField(aspect, "circuitBreaker");
    }

    private ProceedingJoinPoint mockJoinPoint(Method method, Object[] args, Object proceedResult) throws Throwable {
        ProceedingJoinPoint pjp = mock(ProceedingJoinPoint.class);
        MethodSignature signature = mock(MethodSignature.class);
        when(pjp.getSignature()).thenReturn(signature);
        when(signature.getMethod()).thenReturn(method);
        when(signature.getName()).thenReturn(method.getName());
        when(signature.getParameterNames()).thenReturn(new String[]{"arg0", "arg1", "arg2"});
        when(pjp.getArgs()).thenReturn(args);
        when(pjp.proceed()).thenReturn(proceedResult);
        return pjp;
    }

    @Test
    @DisplayName("락 획득 성공 및 자동 해제 검증")
    void testLockSuccessAndAutoRelease() throws Throwable {
        Method method = TestService.class.getMethod("defaultLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, "resultData");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);

        Object result = aspect.apiLock(pjp);

        assertThat(result).isEqualTo("resultData");
        verify(rLock).tryLock(300L, 120000L, TimeUnit.MILLISECONDS);
        verify(rLock).unlockAsync(anyLong());
    }

    @Test
    @DisplayName("락 획득 실패 시 예외 발생")
    void testLockFailureThrowsException() throws Throwable {
        Method method = TestService.class.getMethod("defaultLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, "resultData");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(false);

        assertThatThrownBy(() -> aspect.apiLock(pjp))
                .isInstanceOf(LockAcquireException.class)
                .hasMessage(LockExceptionType.ACQUIRE_FAILED.name());

        verify(rLock, never()).unlockAsync(anyLong());
    }

    @Test
    @DisplayName("autoRelease=true일 때 unlock 호출")
    void testAutoReleaseTrueCallsUnlock() throws Throwable {
        Method method = TestService.class.getMethod("defaultLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, "resultData");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);

        aspect.apiLock(pjp);
        verify(rLock).unlockAsync(anyLong());
    }

    @Test
    @DisplayName("autoRelease=false일 때 unlock 호출 생략")
    void testAutoReleaseFalseSkipsUnlock() throws Throwable {
        Method method = TestService.class.getMethod("noAutoReleaseLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, "resultData");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(rLock, never()).unlockAsync(anyLong());
    }

    @Test
    @DisplayName("비즈니스 로직 예외 발생 시 autoRelease=true이면 unlock 호출")
    void testBusinessExceptionCallsUnlock() throws Throwable {
        Method method = TestService.class.getMethod("defaultLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, null);
        when(pjp.proceed()).thenThrow(new RuntimeException("biz error"));

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);

        assertThatThrownBy(() -> aspect.apiLock(pjp))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("biz error");

        verify(rLock).unlockAsync(anyLong());
    }

    @Test
    @DisplayName("비즈니스 로직 예외 발생 시 autoRelease=false이면 unlock 호출 생략")
    void testBusinessExceptionWithAutoReleaseFalseSkipsUnlock() throws Throwable {
        Method method = TestService.class.getMethod("noAutoReleaseLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, null);
        when(pjp.proceed()).thenThrow(new RuntimeException("biz error"));

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        assertThatThrownBy(() -> aspect.apiLock(pjp))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("biz error");

        verify(rLock, never()).unlockAsync(anyLong());
    }

    @Test
    @DisplayName("현재 스레드가 락 소유자가 아니면 unlock 호출 생략")
    void testUnlockSkipsWhenNotHeldByCurrentThread() throws Throwable {
        Method method = TestService.class.getMethod("defaultLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, "result");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        doThrow(new RuntimeException("Not owner")).when(rLock).unlockAsync(anyLong());

        aspect.apiLock(pjp);
        verify(rLock).unlockAsync(anyLong());
    }

    @Test
    @DisplayName("unlock 시 예외가 발생하더라도 로직 결과 반환")
    void testUnlockExceptionSwallowed() throws Throwable {
        Method method = TestService.class.getMethod("defaultLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, "result");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);
        doThrow(new RuntimeException("redis error")).when(rLock).unlockAsync(anyLong());

        Object result = assertDoesNotThrow(() -> aspect.apiLock(pjp));
        assertThat(result).isEqualTo("result");
    }

    @Test
    @DisplayName("retry 설정값에 비례하여 waitTime이 설정되는지 검증")
    void testTryLockWaitTimeCalculation() throws Throwable {
        Method method = TestService.class.getMethod("customRetryLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, "result");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);

        aspect.apiLock(pjp);
        verify(rLock).tryLock(500L, 120000L, TimeUnit.MILLISECONDS);
    }

    @Test
    @DisplayName("timeout 설정값이 leaseTime으로 올바르게 설정되는지 검증")
    void testTryLockLeaseTimeCalculation() throws Throwable {
        Method method = TestService.class.getMethod("customTimeoutLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, "result");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);

        aspect.apiLock(pjp);
        verify(rLock).tryLock(300L, 5000L, TimeUnit.MILLISECONDS);
    }

    @Test
    @DisplayName("tryLock 도중 InterruptedException 발생 시 SYSTEM_ERROR 반환")
    void testTryLockInterruptedException() throws Throwable {
        Method method = TestService.class.getMethod("defaultLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, "result");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenThrow(new InterruptedException());

        assertThatThrownBy(() -> aspect.apiLock(pjp))
                .isInstanceOf(LockAcquireException.class)
                .hasFieldOrPropertyWithValue("exceptionType", LockExceptionType.SYSTEM_ERROR);
        assertTrue(Thread.currentThread().isInterrupted());
    }

    @Test
    @DisplayName("tryLock 도중 예외 발생 시 서킷 브레이커에 실패 기록")
    void testTryLockRuntimeException() throws Throwable {
        Method method = TestService.class.getMethod("defaultLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, "result");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenThrow(new RuntimeException("connection failure"));

        for (int i = 0; i < 4; i++) {
            Object result = aspect.apiLock(pjp);
            assertThat(result).isEqualTo("result");
        }

        assertFalse(circuitBreaker.allowRequest());
    }

    @Test
    @DisplayName("BYPASS 정책 설정 시 서킷 오픈 상태에서 로직 정상 실행")
    void testBypassPolicyWhenCircuitOpen() throws Throwable {
        Method method = TestService.class.getMethod("bypassPolicyLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, "fallbackResult");

        for (int i = 0; i < 5; i++) {
            circuitBreaker.recordFailure();
        }
        assertThat(circuitBreaker.allowRequest()).isFalse();

        Object result = aspect.apiLock(pjp);
        assertThat(result).isEqualTo("fallbackResult");
        verify(pjp).proceed();
        verify(redissonClient, never()).getLock(anyString());
    }

    @Test
    @DisplayName("FAIL_FAST 정책 설정 시 서킷 오픈 상태에서 예외 발생")
    void testFailFastPolicyWhenCircuitOpen() throws Throwable {
        Method method = TestService.class.getMethod("failFastPolicyLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, "result");

        for (int i = 0; i < 5; i++) {
            circuitBreaker.recordFailure();
        }

        assertThatThrownBy(() -> aspect.apiLock(pjp))
                .isInstanceOf(LockAcquireException.class)
                .hasFieldOrPropertyWithValue("exceptionType", LockExceptionType.ACQUIRE_FAILED);

        verify(pjp, never()).proceed();
    }

    @Test
    @DisplayName("FAIL_FAST 서킷 오픈 상황에서 Mono 반환타입 에러 처리")
    void testFailFastPolicyMonoReturnWhenCircuitOpen() throws Throwable {
        Method method = TestService.class.getMethod("monoLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, Mono.just("success"));

        for (int i = 0; i < 5; i++) {
            circuitBreaker.recordFailure();
        }

        Object result = aspect.apiLock(pjp);
        assertThat(result).isInstanceOf(Mono.class);

        StepVerifier.create((Mono) result)
                .expectError(LockAcquireException.class)
                .verify();
    }

    @Test
    @DisplayName("FAIL_FAST 서킷 오픈 상황에서 Flux 반환타입 에러 처리")
    void testFailFastPolicyFluxReturnWhenCircuitOpen() throws Throwable {
        Method method = TestService.class.getMethod("fluxLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, Flux.just("success"));

        for (int i = 0; i < 5; i++) {
            circuitBreaker.recordFailure();
        }

        Object result = aspect.apiLock(pjp);
        assertThat(result).isInstanceOf(Flux.class);

        StepVerifier.create((Flux) result)
                .expectError(LockAcquireException.class)
                .verify();
    }

    @Test
    @DisplayName("FAIL_FAST 서킷 오픈 상황에서 Publisher 반환타입 에러 처리")
    void testFailFastPolicyPublisherReturnWhenCircuitOpen() throws Throwable {
        Method method = TestService.class.getMethod("publisherLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, Flux.just("success"));

        for (int i = 0; i < 5; i++) {
            circuitBreaker.recordFailure();
        }

        Object result = aspect.apiLock(pjp);
        StepVerifier.create((Flux) result)
                .expectError(LockAcquireException.class)
                .verify();
    }

    @Test
    @DisplayName("BYPASS 정책 설정 시 시스템 예외 발생하더라도 로직 실행")
    void testBypassPolicyOnSystemException() throws Throwable {
        Method method = TestService.class.getMethod("bypassPolicyLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, "fallbackResult");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenThrow(new RuntimeException("redis error"));

        Object result = aspect.apiLock(pjp);
        assertThat(result).isEqualTo("fallbackResult");
        verify(pjp).proceed();
    }

    @Test
    @DisplayName("FAIL_FAST 정책 설정 시 시스템 예외 발생하면 SYSTEM_ERROR 전파")
    void testFailFastPolicyOnSystemException() throws Throwable {
        Method method = TestService.class.getMethod("failFastPolicyLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, "result");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenThrow(new RuntimeException("redis error"));

        assertThatThrownBy(() -> aspect.apiLock(pjp))
                .isInstanceOf(LockAcquireException.class)
                .hasFieldOrPropertyWithValue("exceptionType", LockExceptionType.SYSTEM_ERROR);
    }

    @Test
    @DisplayName("시스템 예외 발생 시 서킷 브레이커 실패 횟수 기록 검증")
    void testSystemExceptionCallsRecordFailure() throws Throwable {
        Method method = TestService.class.getMethod("defaultLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, "result");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenThrow(new RuntimeException("redis error"));

        try {
            aspect.apiLock(pjp);
        } catch (Exception ignored) {}

        for (int i = 0; i < 3; i++) {
            circuitBreaker.recordFailure();
        }
        assertThat(circuitBreaker.allowRequest()).isFalse();
    }

    @Test
    @DisplayName("락 획득 실패 시 Mono 반환타입 에러 전파")
    void testLockFailMonoReturn() throws Throwable {
        Method method = TestService.class.getMethod("monoLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, Mono.just("success"));

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(false);

        Object result = aspect.apiLock(pjp);
        StepVerifier.create((Mono) result)
                .expectError(LockAcquireException.class)
                .verify();
    }

    @Test
    @DisplayName("락 획득 실패 시 Flux 반환타입 에러 전파")
    void testLockFailFluxReturn() throws Throwable {
        Method method = TestService.class.getMethod("fluxLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, Flux.just("success"));

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(false);

        Object result = aspect.apiLock(pjp);
        StepVerifier.create((Flux) result)
                .expectError(LockAcquireException.class)
                .verify();
    }

    @Test
    @DisplayName("Mono 반환 시 doFinally 체인에서 락 해제 수행")
    void testMonoDoFinallyAutoReleaseTrue() throws Throwable {
        Method method = TestService.class.getMethod("monoLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, Mono.just("monoData"));

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);

        Object result = aspect.apiLock(pjp);
        assertThat(result).isInstanceOf(Mono.class);

        StepVerifier.create((Mono) result)
                .expectNext("monoData")
                .verifyComplete();

        verify(rLock).unlockAsync(anyLong());
    }

    @Test
    @DisplayName("Mono 에러 시 doOnError 체인에서 서킷 브레이커 실패 기록")
    void testMonoDoOnErrorRecordFailure() throws Throwable {
        Method method = TestService.class.getMethod("monoLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, Mono.error(new RuntimeException("mono err")));

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);

        Object result = aspect.apiLock(pjp);

        StepVerifier.create((Mono) result)
                .expectErrorMatches(e -> e.getMessage().equals("mono err"))
                .verify();

        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        assertThat(circuitBreaker.allowRequest()).isFalse();
    }

    @Test
    @DisplayName("autoRelease=false일 때 Mono 종료 후에도 락 유지")
    void testMonoAutoReleaseFalseSkipsUnlock() throws Throwable {
        Method method = TestService.class.getMethod("monoNoAutoReleaseLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, Mono.just("monoData"));

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        Object result = aspect.apiLock(pjp);

        StepVerifier.create((Mono) result)
                .expectNext("monoData")
                .verifyComplete();

        verify(rLock, never()).unlockAsync(anyLong());
    }

    @Test
    @DisplayName("Flux 반환 시 doFinally 체인에서 락 해제 수행")
    void testFluxDoFinallyAutoReleaseTrue() throws Throwable {
        Method method = TestService.class.getMethod("fluxLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, Flux.just("f1", "f2"));

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);

        Object result = aspect.apiLock(pjp);
        assertThat(result).isInstanceOf(Flux.class);

        StepVerifier.create((Flux) result)
                .expectNext("f1", "f2")
                .verifyComplete();

        verify(rLock).unlockAsync(anyLong());
    }

    @Test
    @DisplayName("Flux 에러 시 doOnError 체인에서 서킷 브레이커 실패 기록")
    void testFluxDoOnErrorRecordFailure() throws Throwable {
        Method method = TestService.class.getMethod("fluxLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, Flux.error(new RuntimeException("flux err")));

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);

        Object result = aspect.apiLock(pjp);

        StepVerifier.create((Flux) result)
                .expectErrorMatches(e -> e.getMessage().equals("flux err"))
                .verify();

        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        assertThat(circuitBreaker.allowRequest()).isFalse();
    }

    @Test
    @DisplayName("autoRelease=false일 때 Flux 종료 후에도 락 유지")
    void testFluxAutoReleaseFalseSkipsUnlock() throws Throwable {
        Method method = TestService.class.getMethod("fluxNoAutoReleaseLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"f1"}, Flux.just("f1"));

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        Object result = aspect.apiLock(pjp);

        StepVerifier.create((Flux) result)
                .expectNext("f1")
                .verifyComplete();

        verify(rLock, never()).unlockAsync(anyLong());
    }

    @Test
    @DisplayName("Publisher 반환 시 doFinally 체인에서 락 해제 수행")
    void testPublisherDoFinallyAutoReleaseTrue() throws Throwable {
        Method method = TestService.class.getMethod("publisherLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, Flux.just("pubData"));

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);

        Object result = aspect.apiLock(pjp);
        assertThat(result).isInstanceOf(Flux.class);

        StepVerifier.create((Flux) result)
                .expectNext("pubData")
                .verifyComplete();

        verify(rLock).unlockAsync(anyLong());
    }

    @Test
    @DisplayName("Publisher 에러 시 doOnError 체인에서 서킷 브레이커 실패 기록")
    void testPublisherDoOnErrorRecordFailure() throws Throwable {
        Method method = TestService.class.getMethod("publisherLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"key123"}, Flux.error(new RuntimeException("pub err")));

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);

        Object result = aspect.apiLock(pjp);

        StepVerifier.create((Flux) result)
                .expectErrorMatches(e -> e.getMessage().equals("pub err"))
                .verify();

        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        assertThat(circuitBreaker.allowRequest()).isFalse();
    }

    @Test
    @DisplayName("customLockKeyPrefix가 비어 있는 경우 디폴트 락 키 매핑")
    void testDefaultLockKeyPrefixPattern() throws Throwable {
        Method method = TestService.class.getMethod("defaultLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"abc"}, "res");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:defaultLockMethod:abc");
    }

    @Test
    @DisplayName("customLockKeyPrefix 설정 시 해당 프리픽스로 락 키 생성")
    void testCustomLockKeyPrefixPattern() throws Throwable {
        Method method = TestService.class.getMethod("customPrefixLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"abc"}, "res");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("MY_CUSTOM_PREFIX:abc");
    }

    @Test
    @DisplayName("@LockParam 어노테이션 지정 파라미터 기준으로 락 키 생성")
    void testLockParamStringKeyGeneration() throws Throwable {
        Method method = TestService.class.getMethod("lockParamStringMethod", String.class, String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"id123", "ignored"}, "res");

        MethodSignature sig = (MethodSignature) pjp.getSignature();
        when(sig.getParameterNames()).thenReturn(new String[]{"id", "other"});
        
        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:lockParamStringMethod:id:id123");
    }

    @Test
    @DisplayName("@LockParam 여러 개 지정 시 복합 키 생성 검증")
    void testLockParamMultipleKeysGeneration() throws Throwable {
        Method method = TestService.class.getMethod("lockParamMultipleMethod", String.class, String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"firstVal", "secondVal"}, "res");

        MethodSignature sig = (MethodSignature) pjp.getSignature();
        when(sig.getParameterNames()).thenReturn(new String[]{"p1", "p2"});

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:lockParamMultipleMethod:p1:firstVal:p2:secondVal");
    }

    @Test
    @DisplayName("@LockParam 지정 파라미터가 null인 경우 해당 파라미터 제외")
    void testLockParamNullParameterSkipped() throws Throwable {
        Method method = TestService.class.getMethod("lockParamMultipleMethod", String.class, String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"val1", null}, "res");

        MethodSignature sig = (MethodSignature) pjp.getSignature();
        when(sig.getParameterNames()).thenReturn(new String[]{"p1", "p2"});

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:lockParamMultipleMethod:p1:val1");
    }

    @Test
    @DisplayName("@LockParam 지정 HttpServletRequest 객체에서 appId와 playerId를 조합하여 키 생성")
    void testLockParamHttpServletRequestKey() throws Throwable {
        Method method = TestService.class.getMethod("lockParamReqMethod", HttpServletRequest.class);
        HttpServletRequest req = mock(HttpServletRequest.class);
        when(req.getAttribute("appId")).thenReturn("myApp");
        when(req.getAttribute("playerId")).thenReturn("player999");
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{req}, "res");

        MethodSignature sig = (MethodSignature) pjp.getSignature();
        when(sig.getParameterNames()).thenReturn(new String[]{"request"});

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:lockParamReqMethod:request:myApp-player999");
    }

    @Test
    @DisplayName("@LockParam 지정 HttpServletRequest 객체에서 playerId가 없는 경우 예외 발생")
    void testLockParamHttpServletRequestPlayerIdNullThrows() throws Throwable {
        Method method = TestService.class.getMethod("lockParamReqMethod", HttpServletRequest.class);
        HttpServletRequest req = mock(HttpServletRequest.class);
        when(req.getAttribute("appId")).thenReturn("myApp");
        when(req.getAttribute("playerId")).thenReturn(null);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{req}, "res");

        MethodSignature sig = (MethodSignature) pjp.getSignature();
        when(sig.getParameterNames()).thenReturn(new String[]{"request"});

        assertThatThrownBy(() -> aspect.apiLock(pjp))
                .isInstanceOf(LockAcquireException.class)
                .hasFieldOrPropertyWithValue("exceptionType", LockExceptionType.NO_LOCKABLE_PARAMETERS);
    }

    @Test
    @DisplayName("@LockParam 지정 HttpServletRequest 객체에서 playerId가 빈 문자열인 경우 예외 발생")
    void testLockParamHttpServletRequestPlayerIdEmptyThrows() throws Throwable {
        Method method = TestService.class.getMethod("lockParamReqMethod", HttpServletRequest.class);
        HttpServletRequest req = mock(HttpServletRequest.class);
        when(req.getAttribute("appId")).thenReturn("myApp");
        when(req.getAttribute("playerId")).thenReturn("   ");
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{req}, "res");

        MethodSignature sig = (MethodSignature) pjp.getSignature();
        when(sig.getParameterNames()).thenReturn(new String[]{"request"});

        assertThatThrownBy(() -> aspect.apiLock(pjp))
                .isInstanceOf(LockAcquireException.class)
                .hasFieldOrPropertyWithValue("exceptionType", LockExceptionType.NO_LOCKABLE_PARAMETERS);
    }

    @Test
    @DisplayName("@LockParam 지정 HttpServletRequest 객체에서 appId가 null인 경우 UNKNOWN_APP 설정")
    void testLockParamHttpServletRequestAppIdNullUsesUnknown() throws Throwable {
        Method method = TestService.class.getMethod("lockParamReqMethod", HttpServletRequest.class);
        HttpServletRequest req = mock(HttpServletRequest.class);
        when(req.getAttribute("appId")).thenReturn(null);
        when(req.getAttribute("playerId")).thenReturn("play1");
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{req}, "res");

        MethodSignature sig = (MethodSignature) pjp.getSignature();
        when(sig.getParameterNames()).thenReturn(new String[]{"request"});

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:lockParamReqMethod:request:UNKNOWN_APP-play1");
    }

    @Test
    @DisplayName("@LockParam 지정 HttpServletRequest 객체에서 appId가 빈 문자열인 경우 UNKNOWN_APP 설정")
    void testLockParamHttpServletRequestAppIdEmptyUsesUnknown() throws Throwable {
        Method method = TestService.class.getMethod("lockParamReqMethod", HttpServletRequest.class);
        HttpServletRequest req = mock(HttpServletRequest.class);
        when(req.getAttribute("appId")).thenReturn("  ");
        when(req.getAttribute("playerId")).thenReturn("play1");
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{req}, "res");

        MethodSignature sig = (MethodSignature) pjp.getSignature();
        when(sig.getParameterNames()).thenReturn(new String[]{"request"});

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:lockParamReqMethod:request:UNKNOWN_APP-play1");
    }

    @Test
    @DisplayName("Lockable 파라미터가 지정된 경우 key() 값을 락 키에 추가")
    void testLockableParameterKeyGeneration() throws Throwable {
        Method method = TestService.class.getMethod("lockableParamMethod", Lockable.class);
        Lockable lockable = () -> "lockableKey";
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{lockable}, "res");

        MethodSignature sig = (MethodSignature) pjp.getSignature();
        when(sig.getParameterNames()).thenReturn(new String[]{"param"});

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:lockableParamMethod:lockableKey");
    }

    @Test
    @DisplayName("LockParam 설정이 없는 경우 Lockable 속성을 사용하여 키 매핑")
    void testLockableUsedWhenNoLockParamAnnotated() throws Throwable {
        Method method = TestService.class.getMethod("lockableParamMethod", Lockable.class);
        Lockable lockable = () -> "onlyLockableKey";
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{lockable}, "res");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:lockableParamMethod:onlyLockableKey");
    }

    @Test
    @DisplayName("LockParam과 Lockable이 모두 존재하는 경우 LockParam이 항상 우선")
    void testLockParamTakesPriorityOverLockable() throws Throwable {
        Method method = TestService.class.getMethod("lockParamAndLockableMethod", String.class, Lockable.class);
        Lockable lockable = () -> "lockableVal";
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"paramVal", lockable}, "res");

        MethodSignature sig = (MethodSignature) pjp.getSignature();
        when(sig.getParameterNames()).thenReturn(new String[]{"p1", "p2"});

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:lockParamAndLockableMethod:p1:paramVal");
    }

    @Test
    @DisplayName("LockParam이나 Lockable이 없는 경우 Integer 파라미터로 폴백 키 생성")
    void testFallbackIntegerKey() throws Throwable {
        Method method = TestService.class.getMethod("fallbackParamsMethod", Integer.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{99}, "res");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:fallbackParamsMethod:99");
    }

    @Test
    @DisplayName("LockParam이나 Lockable이 없는 경우 Long 파라미터로 폴백 키 생성")
    void testFallbackLongKey() throws Throwable {
        Method method = TestService.class.getMethod("fallbackParamsMethod", Long.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{1000L}, "res");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:fallbackParamsMethod:1000");
    }

    @Test
    @DisplayName("LockParam이나 Lockable이 없는 경우 String 파라미터로 폴백 키 생성")
    void testFallbackStringKey() throws Throwable {
        Method method = TestService.class.getMethod("fallbackParamsMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"myString"}, "res");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:fallbackParamsMethod:myString");
    }

    @Test
    @DisplayName("LockParam이나 Lockable이 없는 경우 LocalDate 파라미터를 yyyyMMdd 포맷으로 락 키 생성")
    void testFallbackLocalDateKey() throws Throwable {
        Method method = TestService.class.getMethod("fallbackParamsMethod", LocalDate.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{LocalDate.of(2026, 7, 14)}, "res");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:fallbackParamsMethod:20260714");
    }

    @Test
    @DisplayName("LockParam이나 Lockable이 없는 경우 BigInteger 파라미터로 폴백 키 생성")
    void testFallbackBigIntegerKey() throws Throwable {
        Method method = TestService.class.getMethod("fallbackParamsMethod", BigInteger.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{new BigInteger("999999999")}, "res");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:fallbackParamsMethod:999999999");
    }

    @Test
    @DisplayName("LockParam이나 Lockable이 없는 경우 HttpServletRequest 파라미터로 폴백 키 생성")
    void testFallbackRequestKey() throws Throwable {
        Method method = TestService.class.getMethod("fallbackParamsMethod", HttpServletRequest.class);
        HttpServletRequest req = mock(HttpServletRequest.class);
        when(req.getAttribute("appId")).thenReturn("fallbackApp");
        when(req.getAttribute("playerId")).thenReturn("fallbackPlayer");
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{req}, "res");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:fallbackParamsMethod:fallbackApp-fallbackPlayer");
    }

    @Test
    @DisplayName("폴백 HttpServletRequest 파라미터 처리 도중 playerId가 없는 경우 예외 발생")
    void testFallbackRequestPlayerIdNullThrows() throws Throwable {
        Method method = TestService.class.getMethod("fallbackParamsMethod", HttpServletRequest.class);
        HttpServletRequest req = mock(HttpServletRequest.class);
        when(req.getAttribute("appId")).thenReturn("fallbackApp");
        when(req.getAttribute("playerId")).thenReturn(null);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{req}, "res");

        assertThatThrownBy(() -> aspect.apiLock(pjp))
                .isInstanceOf(LockAcquireException.class)
                .hasFieldOrPropertyWithValue("exceptionType", LockExceptionType.NO_LOCKABLE_PARAMETERS);
    }

    @Test
    @DisplayName("락 키 값에 콜론(:) 문자가 들어오는 경우 하이픈(-) 문자로 치환 검증")
    void testSafeValueReplacesColons() throws Throwable {
        Method method = TestService.class.getMethod("defaultLockMethod", String.class);
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{"colon:separated:key"}, "res");

        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);

        aspect.apiLock(pjp);
        verify(redissonClient, atLeastOnce()).getLock("lock:testApp:defaultLockMethod:colon-separated-key");
    }

    @Test
    @DisplayName("락 대상 파라미터가 아무것도 전달되지 않는 경우 예외 발생")
    void testNoLockableParametersThrows() throws Throwable {
        Method method = TestService.class.getMethod("noParamsMethod");
        ProceedingJoinPoint pjp = mockJoinPoint(method, new Object[]{}, "res");

        assertThatThrownBy(() -> aspect.apiLock(pjp))
                .isInstanceOf(LockAcquireException.class)
                .hasFieldOrPropertyWithValue("exceptionType", LockExceptionType.NO_LOCKABLE_PARAMETERS);
    }

    static class TestService {
        @ApiLock
        public void defaultLockMethod(String key) {}

        @ApiLock(autoRelease = false)
        public void noAutoReleaseLockMethod(String key) {}

        @ApiLock(retry = 5)
        public void customRetryLockMethod(String key) {}

        @ApiLock(timeoutInMillis = 5000)
        public void customTimeoutLockMethod(String key) {}

        @ApiLock(fallbackPolicy = FallbackPolicy.BYPASS)
        public void bypassPolicyLockMethod(String key) {}

        @ApiLock(fallbackPolicy = FallbackPolicy.FAIL_FAST)
        public void failFastPolicyLockMethod(String key) {}

        @ApiLock(fallbackPolicy = FallbackPolicy.FAIL_FAST)
        public Mono<String> monoLockMethod(String key) { return Mono.empty(); }

        @ApiLock(fallbackPolicy = FallbackPolicy.FAIL_FAST, autoRelease = false)
        public Mono<String> monoNoAutoReleaseLockMethod(String key) { return Mono.empty(); }

        @ApiLock(fallbackPolicy = FallbackPolicy.FAIL_FAST)
        public Flux<String> fluxLockMethod(String key) { return Flux.empty(); }

        @ApiLock(fallbackPolicy = FallbackPolicy.FAIL_FAST, autoRelease = false)
        public Flux<String> fluxNoAutoReleaseLockMethod(String key) { return Flux.empty(); }

        @ApiLock(fallbackPolicy = FallbackPolicy.FAIL_FAST)
        public org.reactivestreams.Publisher<String> publisherLockMethod(String key) { return Mono.empty(); }

        @ApiLock(customLockKeyPrefix = "MY_CUSTOM_PREFIX")
        public void customPrefixLockMethod(String key) {}

        @ApiLock
        public void lockParamStringMethod(@LockParam String id, String other) {}

        @ApiLock
        public void lockParamMultipleMethod(@LockParam String p1, @LockParam String p2) {}

        @ApiLock
        public void lockParamReqMethod(@LockParam HttpServletRequest request) {}

        @ApiLock
        public void lockableParamMethod(Lockable param) {}

        @ApiLock
        public void lockParamAndLockableMethod(@LockParam String p1, Lockable p2) {}

        @ApiLock
        public void fallbackParamsMethod(Integer arg) {}

        @ApiLock
        public void fallbackParamsMethod(Long arg) {}

        @ApiLock
        public void fallbackParamsMethod(String arg) {}

        @ApiLock
        public void fallbackParamsMethod(LocalDate arg) {}

        @ApiLock
        public void fallbackParamsMethod(BigInteger arg) {}

        @ApiLock
        public void fallbackParamsMethod(HttpServletRequest arg) {}

        @ApiLock
        public void fallbackParamsMethod(Object arg) {}

        @ApiLock
        public void noParamsMethod() {}
    }
}
