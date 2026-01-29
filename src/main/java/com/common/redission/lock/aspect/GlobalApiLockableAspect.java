package com.common.redission.lock.aspect;

import com.common.redission.lock.aspect.annotation.ApiLock;
import com.common.redission.lock.constant.LockExceptionType;
import com.common.redission.lock.exception.LockAcquireException;
import com.common.redission.lock.resource.ApiLockProperties;
import com.common.redission.lock.resource.ApiLockResult;
import com.common.redission.lock.resource.Lockable;
import com.common.redission.lock.resource.RedisRedLockResult;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.beans.factory.annotation.Qualifier;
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

    private static final String KEY_PREFIX = "prefix";

    public GlobalApiLockableAspect(@Qualifier("apiLockRedisTemplate") RedisTemplate<String, Object> redisTemplate) {
        this.redisTemplate = redisTemplate;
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

        ApiLockResult lockResult = lock(pjp, apiLockProperties);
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
                ? KEY_PREFIX + "-" + methodSignature.getName()
                : apiLockProperties.customLockKeyPrefix();

        String lockKey = getLockKey(methodName, signatureArgs, method.getParameterAnnotations());

        int count = 0;
        while (count <= apiLockProperties.retry()) {
            Boolean success = redisTemplate.opsForValue().setIfAbsent(
                    lockKey,
                    lockUniqueId,
                    Duration.ofMillis(apiLockProperties.timeoutInMillis())
            );

            if (Boolean.TRUE.equals(success)) {
                return new ApiLockResult(lockKey, new RedisRedLockResult(true, lockUniqueId));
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

    private boolean isSystemException(Exception e) {
        return !(e instanceof LockAcquireException);
    }

    private String getLockKey(String methodName, Object[] signatureArgs, Annotation[][] argAnnotations) {
        if (signatureArgs.length == 0) {
            throw new LockAcquireException(LockExceptionType.NO_LOCKABLE_OBJECT);
        }

        List<Object> lockParamArgs = new ArrayList<>();
        for (int i = 0; i < signatureArgs.length; i++) {
            for (Annotation annotation : argAnnotations[i]) {
                if (annotation.annotationType().equals(com.common.redission.lock.resource.annotation.LockParam.class)) {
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
                        a instanceof BigInteger)
                .collect(Collectors.toList());
    }

    private String replaceAllSpecialCharacter(String key) {
        return key.replaceAll("([\\r\\t\\n,]|\\s)+", "");
    }

    private Method extractMethod(ProceedingJoinPoint joinPoint) {
        return ((MethodSignature) joinPoint.getSignature()).getMethod();
    }
}