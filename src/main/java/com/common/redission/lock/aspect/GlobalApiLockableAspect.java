package com.common.redission.lock.aspect;

import com.common.redission.lock.aspect.annotation.ApiLock;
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
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.data.redis.core.RedisTemplate;

import java.lang.annotation.Annotation;
import java.lang.reflect.Method;
import java.math.BigInteger;
import java.time.Duration;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.stream.Collectors;

@Slf4j
@Aspect
public class GlobalApiLockableAspect implements Ordered {
    private final RedisTemplate<String, Object> redisTemplate;
    private final String applicationName;

    private static final String KEY_PREFIX = "prefix";
    /**
     * 장비가 문제가 있거나 *통신에 문제가 있는 경우 Circuit 을 관리하기 위한 구현체
     * 내부적으로는 데이터와 판단 기준을 글로벌 캐시가 아닌 로컬 메모리(각 서버)에만 저장하고 있음
     * (네트워크 문제가 대다수일 것으로 추측. 1대의 서버가 문제가 생겼을 경우 전체 서버에 잘못된 판단이 전파되지 않기 위함)
     *
     * 또한, 외부 기능 의존성을 낮추기 위해 resilence4j 는 사용하지 않고 직접 구현
     */
    private final CircuitBreaker circuitBreaker = new CircuitBreaker();

    public GlobalApiLockableAspect(@Qualifier("apiLockRedisTemplate") RedisTemplate<String, Object> redisTemplate,
                                   @Value("${spring.application.name:application}") String applicationName) {
        this.redisTemplate = redisTemplate;
        this.applicationName = applicationName;
    }

    private static final int MAX_RETRY_DELAY = 100;

    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE - 99;
    }

    @Around("@annotation(com.common.redission.lock.aspect.annotation.ApiLock)")
    public Object apiLock(ProceedingJoinPoint pjp) throws Throwable {
        Method keyByMethod = extractMethod(pjp);
        ApiLock apiLock = keyByMethod.getAnnotation(ApiLock.class);
        ApiLockProperties apiLockProperties = ApiLockProperties.of(apiLock);

        ApiLockResult lockResult;

        if (!circuitBreaker.allowRequest()) {
            log.warn("circuit breaker is open. bypassing apiLock");
            // 락 없이 실제 비즈니스 로직을 계속 진행합니다 (fail-open / bypass 동작)
            return pjp.proceed();
        }

        try {
            lockResult = lock(pjp, apiLockProperties);
        } catch (LockAcquireException e) {
            // 로직 예외 (ex/ 다른 누군가가 락을 점유 중) 는 발생했지만 Redis 자체는 정상
            // lock() 내부에서 이미 기록되었으므로 여기서는 추가 기록 불필요
            throw e;
        } catch (Exception e) {
            // 예상치 못한 시스템 예외 (ex/ Redis 연결 실패)
            // 회로 차단기에 실패를 기록하여 잠재적으로 차단이 발동
            circuitBreaker.recordFailure();
            log.error("distributed lock error! fallback to proceed. method: {}", keyByMethod.getName(), e);
            // 에러가 발생하더라도 진행하도록 폴백 처리 (Bypass)
            return pjp.proceed();
        }

        String lockKey = lockResult.lockKey();
        RedisRedLockResult redisRedLockResult = lockResult.redisRedLockResult();

        boolean isLockOwner = redisRedLockResult.lockValid();

        try {
            if (isLockOwner) {
                return pjp.proceed();
            } else {
                log.info("lock failed | lockKey: {}", lockKey);
                throw new LockAcquireException(LockExceptionType.ACQUIRE_FAILED);
            }
        } finally {
            if (isLockOwner && apiLock.autoRelease()) {
                try {
                    redisTemplate.delete(lockKey);
                } catch (Exception e) {
                    log.warn("unlock failed | key: {}", lockKey);
                }
            }
        }
    }

    private ApiLockResult lock(ProceedingJoinPoint pjp, ApiLockProperties apiLockProperties) {
        String lockUniqueId = UUID.randomUUID().toString();

        Object[] signatureArgs = pjp.getArgs();
        MethodSignature methodSignature = (MethodSignature) pjp.getSignature();
        Method method = methodSignature.getMethod();

        String methodName = apiLockProperties.customLockKeyPrefix().isBlank()
                ? KEY_PREFIX + "-" + applicationName + "-" + methodSignature.getName()
                : apiLockProperties.customLockKeyPrefix();

        String lockKey = getLockKey(methodName, signatureArgs, method.getParameterAnnotations());

        int count = 0;
        while (count <= apiLockProperties.retry()) {
            long start = System.currentTimeMillis();
            try {
                Boolean success = redisTemplate.opsForValue().setIfAbsent(
                        lockKey,
                        lockUniqueId,
                        Duration.ofMillis(apiLockProperties.timeoutInMillis()));
                long elapsed = System.currentTimeMillis() - start;
                circuitBreaker.record(elapsed);

                if (Boolean.TRUE.equals(success)) {
                    return new ApiLockResult(lockKey, new RedisRedLockResult(true, lockUniqueId));
                }
            } catch (Exception e) {
                // Redis 호출 중 에러 발생 시 실패 기록
                circuitBreaker.recordFailure();
                throw e;
            }

            try {
                Thread.sleep((long) (Math.random() * MAX_RETRY_DELAY));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new LockAcquireException(LockExceptionType.SYSTEM_ERROR);
            }
            count++;
        }

        return new ApiLockResult(lockKey, RedisRedLockResult.fail(lockKey));
    }

    private String getLockKey(String methodName, Object[] signatureArgs, Annotation[][] argAnnotations) {
        if (signatureArgs.length == 0) {
            throw new LockAcquireException(LockExceptionType.NO_LOCKABLE_OBJECT);
        }

        List<Object> lockParamArgs = new ArrayList<>();
        for (int i = 0; i < signatureArgs.length; i++) {
            for (Annotation annotation : argAnnotations[i]) {
                if (annotation.annotationType().equals(LockParam.class)) {
                    lockParamArgs.add(signatureArgs[i]);
                    break;
                }
            }
        }

        if (!lockParamArgs.isEmpty()) {
            return makeLockKeyByArguments(methodName, lockParamArgs.toArray());
        }

        for (Object signatureArg : signatureArgs) {
            if (signatureArg instanceof Lockable) {
                String lockKey = replaceAllSpecialCharacter(((Lockable) signatureArg).key());
                return methodName + "-" + lockKey;
            }
        }

        return makeLockKeyByArguments(methodName, signatureArgs);
    }

    private String makeLockKeyByArguments(String methodName, Object[] signatureArgs) {
        List<Object> args = getLockableArguments(signatureArgs);
        if (args.isEmpty()) {
            throw new LockAcquireException(LockExceptionType.NO_LOCKABLE_PARAMETERS);
        }
        return generateLockableKeyName(methodName, args);
    }

    private String generateLockableKeyName(String methodName, List<Object> args) {
        StringBuilder generatedKey = new StringBuilder(methodName);
        for (Object arg : args) {
            String value;
            if (arg instanceof Lockable) {
                value = replaceAllSpecialCharacter(((Lockable) arg).key());
            } else if (arg instanceof HttpServletRequest) {
                HttpServletRequest req = (HttpServletRequest) arg;
                String appId = (String) req.getAttribute("appId");
                String playerId = (String) req.getAttribute("playerId");
                String rawKey = (appId != null ? appId : "null") + "-" + (playerId != null ? playerId : "null");
                value = replaceAllSpecialCharacter(rawKey);
            } else if (arg instanceof LocalDate) {
                value = DateTimeFormatter.ofPattern("yyyyMMdd").format((LocalDate) arg);
                value = value.replaceAll("[^0-9a-zA-Z]", "");
            } else {
                value = arg.toString().replaceAll("[^0-9a-zA-Z]", "");
            }
            generatedKey.append("-").append(value);
        }
        return generatedKey.toString();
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

    private String replaceAllSpecialCharacter(String key) {
        return key.replaceAll("([\\r\\t\\n,]|\\s)+", "");
    }

    private Method extractMethod(ProceedingJoinPoint joinPoint) {
        return ((MethodSignature) joinPoint.getSignature()).getMethod();
    }
}