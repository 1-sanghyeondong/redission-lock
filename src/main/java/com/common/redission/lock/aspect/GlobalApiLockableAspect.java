package com.common.redission.lock.aspect;

import com.common.redission.lock.aspect.annotation.ApiLock;
import com.common.redission.lock.aspect.annotation.FallbackPolicy;
import com.common.redission.lock.constant.LockExceptionType;
import com.common.redission.lock.exception.LockAcquireException;
import com.common.redission.lock.resource.ApiLockProperties;
import com.common.redission.lock.resource.ApiLockResult;
import com.common.redission.lock.resource.Lockable;
import com.common.redission.lock.resource.RedisRedLockResult;
import com.common.redission.lock.resource.annotation.LockParam;
import com.common.redission.lock.support.CircuitBreaker;

import jakarta.servlet.http.HttpServletRequest;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.lang.annotation.Annotation;
import java.lang.reflect.Method;
import java.math.BigInteger;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Slf4j
@Aspect
@Order(Ordered.LOWEST_PRECEDENCE - 99)
@SuppressWarnings("ReactiveStreamsUnusedPublisher")
public class GlobalApiLockableAspect {
    private final RedissonClient redissonClient;
    private final String applicationName;

    private static final String KEY_PREFIX = "lock";
    /**
     * 장비가 문제가 있거나 *통신에 문제가 있는 경우 Circuit 을 관리하기 위한 구현체
     * 내부적으로는 데이터와 판단 기준을 글로벌 캐시가 아닌 로컬 메모리(각 서버)에만 저장하고 있음
     * (네트워크 문제가 대다수일 것으로 추측. 1대의 서버가 문제가 생겼을 경우 전체 서버에 잘못된 판단이 전파되지 않기 위함)
     *
     * 또한, 외부 기능 의존성을 낮추기 위해 resilence4j 는 사용하지 않고 직접 구현
     */
    private final CircuitBreaker circuitBreaker = new CircuitBreaker();

    public GlobalApiLockableAspect(
            @Qualifier("apiLockRedissonClient") RedissonClient redissonClient,
            @Value("${spring.application.name:application}") String applicationName) {
        this.redissonClient = redissonClient;
        this.applicationName = applicationName;
    }

    @Around("@annotation(com.common.redission.lock.aspect.annotation.ApiLock)")
    public Object apiLock(ProceedingJoinPoint pjp) throws Throwable {
        Method keyByMethod = extractMethod(pjp);
        ApiLock apiLock = keyByMethod.getAnnotation(ApiLock.class);
        ApiLockProperties apiLockProperties = ApiLockProperties.of(apiLock);

        if (!circuitBreaker.allowRequest()) {
            log.warn("circuit breaker is open. fallback policy: {}", apiLock.fallbackPolicy());
            if (apiLock.fallbackPolicy() == FallbackPolicy.FAIL_FAST) {
                var e = new LockAcquireException(LockExceptionType.ACQUIRE_FAILED);
                Class<?> returnType = keyByMethod.getReturnType();
                if (Mono.class.isAssignableFrom(returnType))
                    return Mono.error(e);
                if (Flux.class.isAssignableFrom(returnType))
                    return Flux.error(e);
                if (Publisher.class.isAssignableFrom(returnType))
                    return Flux.error(e);
                throw e;
            }

            // 락 없이 실제 비즈니스 로직을 계속 진행합니다 (fail-open / bypass 동작)
            return pjp.proceed();
        }

        ApiLockResult lockResult;
        try {
            lockResult = lock(pjp, apiLockProperties);
        } catch (LockAcquireException e) {
            log.debug("lock acquisition failed logic exception | method: {}", keyByMethod.getName());
            Class<?> returnType = keyByMethod.getReturnType();
            if (Mono.class.isAssignableFrom(returnType))
                return Mono.error(e);
            if (Flux.class.isAssignableFrom(returnType))
                return Flux.error(e);
            if (Publisher.class.isAssignableFrom(returnType))
                return Flux.error(e);
            throw e;
        } catch (Exception e) {
            // 예상치 못한 시스템 예외 (ex/ Redis 연결 실패)
            // 회로 차단기에 실패를 기록하여 잠재적으로 차단이 발동
            circuitBreaker.recordFailure();
            log.error("distributed lock error! fallback to proceed | method: {}", keyByMethod.getName(), e);
            if (apiLock.fallbackPolicy() == FallbackPolicy.FAIL_FAST) {
                throw new LockAcquireException(LockExceptionType.SYSTEM_ERROR);
            }

            // 에러가 발생하더라도 진행하도록 폴백 처리 (Bypass)
            return pjp.proceed();
        }

        String lockKey = lockResult.lockKey();
        RedisRedLockResult redisRedLockResult = lockResult.redisRedLockResult();
        String lockUniqueId = redisRedLockResult.lockUniqueId();
        boolean isLockOwner = redisRedLockResult.lockValid();

        if (!isLockOwner) {
            log.info("lock failed | key: {}", lockKey);
            Class<?> returnType = keyByMethod.getReturnType();
            if (Mono.class.isAssignableFrom(returnType)) {
                return Mono.error(new LockAcquireException(LockExceptionType.ACQUIRE_FAILED));
            } else if (Publisher.class.isAssignableFrom(returnType)) {
                return Flux.error(new LockAcquireException(LockExceptionType.ACQUIRE_FAILED));
            }
            throw new LockAcquireException(LockExceptionType.ACQUIRE_FAILED);
        }

        log.debug("lock acquired | key: {}, uniqueId: {}", lockKey, lockUniqueId);

        // 락 획득 성공 시 proceeding
        Object result;
        try {
            log.debug("proceeding business logic | key: {}", lockKey);
            result = pjp.proceed();
        } catch (Throwable t) {
            log.debug("exception during business logic. releasing lock | key: {}", lockKey);
            if (apiLock.autoRelease()) {
                releaseLock(lockKey, lockUniqueId);
            }
            throw t;
        }

        if (result instanceof Mono) {
            return ((Mono<?>) result)
                    .doOnError(e -> {
                        log.debug("mono error detected. recording failure | key: {}", lockKey);
                        circuitBreaker.recordFailure();
                    })
                    .doFinally(signalType -> {
                        log.debug("mono finalized (signal: {}). releasing lock | key: {}", signalType, lockKey);
                        if (apiLock.autoRelease()) {
                            releaseLock(lockKey, lockUniqueId);
                        }
                    });
        } else if (result instanceof Flux) {
            return ((Flux<?>) result)
                    .doOnError(e -> {
                        log.debug("flux error detected. recording failure | key: {}", lockKey);
                        circuitBreaker.recordFailure();
                    })
                    .doFinally(signalType -> {
                        log.debug("flux finalized (signal: {}). releasing lock | key: {}", signalType, lockKey);
                        if (apiLock.autoRelease()) {
                            releaseLock(lockKey, lockUniqueId);
                        }
                    });
        } else if (result instanceof Publisher) {
            return Flux.from((Publisher<?>) result)
                    .doOnError(e -> circuitBreaker.recordFailure())
                    .doFinally(signalType -> {
                        log.debug("publisher finalized (signal: {}). releasing lock | key: {}", signalType, lockKey);
                        if (apiLock.autoRelease()) {
                            releaseLock(lockKey, lockUniqueId);
                        }
                    });
        } else {
            // 동기 방식
            log.debug("synchronous execution finished. releasing lock | key: {}", lockKey);
            if (apiLock.autoRelease()) {
                releaseLock(lockKey, lockUniqueId);
            }
            return result;
        }
    }

    private void releaseLock(String lockKey, String uniqueId) {
        try {
            log.debug("attempting to release lock | key: {}, uniqueId: {}", lockKey, uniqueId);
            RLock lock = redissonClient.getLock(lockKey);
            long threadId;
            try {
                threadId = Long.parseLong(uniqueId);
            } catch (NumberFormatException e) {
                // fallback for non-numeric uniqueId (e.g. mock test cases using UUID or custom string)
                if (lock.isHeldByCurrentThread()) {
                    lock.unlock();
                    log.debug("lock released successfully (fallback to current thread) | key: {}", lockKey);
                } else {
                    log.debug("lock release skipped (fallback, not held by current thread) | key: {}", lockKey);
                }
                return;
            }
            lock.unlockAsync(threadId);
            log.debug("lock release requested asynchronously | key: {}, threadId: {}", lockKey, threadId);
        } catch (Exception e) {
            log.warn("unlock failed system error | key: {}", lockKey, e);
        }
    }

    private ApiLockResult lock(ProceedingJoinPoint pjp, ApiLockProperties apiLockProperties) {
        MethodSignature methodSignature = (MethodSignature) pjp.getSignature();

        String prefix = apiLockProperties.customLockKeyPrefix().isBlank()
                ? KEY_PREFIX + ":" + applicationName + ":" + methodSignature.getName()
                : apiLockProperties.customLockKeyPrefix();

        String lockKey = getLockKey(prefix, pjp, methodSignature);
        log.debug("generated lock | key: {}", lockKey);

        RLock lock = redissonClient.getLock(lockKey);
        long waitTime = apiLockProperties.retry() * 100L;
        long leaseTime = apiLockProperties.timeoutInMillis();

        long start = System.currentTimeMillis();
        try {
            boolean success = lock.tryLock(waitTime, leaseTime, TimeUnit.MILLISECONDS);
            circuitBreaker.record(System.currentTimeMillis() - start);

            if (success) {
                String lockUniqueId = String.valueOf(Thread.currentThread().getId());
                log.debug("acquired lock | key: {}, uniqueId: {}", lockKey, lockUniqueId);
                return new ApiLockResult(lockKey, new RedisRedLockResult(true, lockUniqueId));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LockAcquireException(LockExceptionType.SYSTEM_ERROR);
        } catch (Exception e) {
            circuitBreaker.recordFailure();
            throw e;
        }

        log.debug("failed to acquire lock after waitTime | key: {}", lockKey);
        return new ApiLockResult(lockKey, RedisRedLockResult.fail(lockKey));
    }

    private String getLockKey(String prefix, ProceedingJoinPoint pjp, MethodSignature methodSignature) {
        Object[] args = pjp.getArgs();
        String[] paramNames = methodSignature.getParameterNames();
        Method method = methodSignature.getMethod();
        Annotation[][] paramAnnotations = method.getParameterAnnotations();

        StringBuilder keyBuilder = new StringBuilder(prefix);

        boolean hasLockParam = false;
        if (paramNames != null && args.length > 0) {
            for (int i = 0; i < args.length; i++) {
                if (args[i] == null)
                    continue;

                boolean isAnnotated = false;
                for (Annotation annotation : paramAnnotations[i]) {
                    if (annotation.annotationType().equals(LockParam.class)) {
                        isAnnotated = true;
                        break;
                    }
                }

                if (isAnnotated) {
                    hasLockParam = true;
                    String paramName = paramNames[i];
                    String paramValue;

                    if (args[i] instanceof HttpServletRequest req) {
                        String appId = (String) req.getAttribute("appId");
                        String playerId = (String) req.getAttribute("playerId");

                        if (playerId == null || playerId.trim().isEmpty()) {
                            log.error("Lock generation failed: playerId is missing in HttpServletRequest | method: {}", method.getName());
                            throw new LockAcquireException(LockExceptionType.NO_LOCKABLE_PARAMETERS);
                        }

                        String safeAppId = (appId != null && !appId.trim().isEmpty()) ? appId : "UNKNOWN_APP";
                        paramValue = safeAppId + ":" + playerId;
                    } else {
                        paramValue = args[i].toString();
                    }

                    keyBuilder.append(":").append(paramName).append(":").append(safeValue(paramValue));
                }
            }
        }

        if (hasLockParam) {
            return keyBuilder.toString();
        }

        for (Object arg : args) {
            if (arg instanceof Lockable) {
                return prefix + ":" + safeValue(((Lockable) arg).key());
            }
        }

        return makeLockKeyByArguments(prefix, args);
    }

    private String makeLockKeyByArguments(String prefix, Object[] signatureArgs) {
        List<Object> args = getLockableArguments(signatureArgs);
        if (args.isEmpty()) {
            throw new LockAcquireException(LockExceptionType.NO_LOCKABLE_PARAMETERS);
        }

        StringBuilder keyBuilder = new StringBuilder(prefix);
        for (Object arg : args) {
            String value;
            if (arg instanceof Lockable) {
                value = ((Lockable) arg).key();
            } else if (arg instanceof HttpServletRequest req) {
                String appId = (String) req.getAttribute("appId");
                String playerId = (String) req.getAttribute("playerId");

                if (playerId == null || playerId.trim().isEmpty()) {
                    log.error("Lock generation failed: playerId is missing in HttpServletRequest");
                    throw new LockAcquireException(LockExceptionType.NO_LOCKABLE_PARAMETERS);
                }

                String safeAppId = (appId != null && !appId.trim().isEmpty()) ? appId : "UNKNOWN_APP";
                value = safeAppId + ":" + playerId;
            } else if (arg instanceof LocalDate) {
                value = DateTimeFormatter.ofPattern("yyyyMMdd").format((LocalDate) arg);
            } else {
                value = arg.toString();
            }
            keyBuilder.append(":").append(safeValue(value));
        }
        return keyBuilder.toString();
    }

    private String safeValue(String value) {
        if (value == null) {
            return "null";
        }
        return value.replaceAll(":", "-").trim();
    }

    private List<Object> getLockableArguments(Object[] signatureArgs) {
        return Arrays.stream(signatureArgs)
                .filter(Objects::nonNull)
                .filter(a -> a instanceof Lockable ||
                        a instanceof Integer ||
                        a instanceof Long ||
                        a instanceof String ||
                        a instanceof Short ||
                        a instanceof Double ||
                        a instanceof LocalDate ||
                        a instanceof BigInteger ||
                        a instanceof HttpServletRequest)
                .collect(Collectors.toList());
    }

    private Method extractMethod(ProceedingJoinPoint joinPoint) {
        return ((MethodSignature) joinPoint.getSignature()).getMethod();
    }
}