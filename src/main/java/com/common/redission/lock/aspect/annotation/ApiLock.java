package com.common.redission.lock.aspect.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface ApiLock {
    /**
     * 락의 유효 시간 (밀리초 단위)
     * 기본값 2분. 비즈니스 로직이 이 시간보다 길어지면 락이 자동 해제되어 동시성 문제가 생길 수 있음
     */
    int timeoutInMillis() default (60 * 1000) * 2;

    /**
     * 락 획득 실패 시 재시도 횟수. 0이면 1회 시도 후 바로 실패 처리
     */
    int retry() default 3;

    /**
     * 비즈니스 로직 종료 후 락을 즉시 해제할지 여부
     * false 일 경우 timeoutInMillis 동안 락이 유지됨 (중복 요청 방지용)
     */
    boolean autoRelease() default true;

    /**
     * 기본 생성 규칙 대신 사용할 커스텀 락 키
     */
    String customLockKeyPrefix() default "";

    /**
     * 락 획득 실패 혹은 서킷 오픈 시 적용할 대처 정책
     */
    FallbackPolicy fallbackPolicy() default FallbackPolicy.BYPASS;
}
