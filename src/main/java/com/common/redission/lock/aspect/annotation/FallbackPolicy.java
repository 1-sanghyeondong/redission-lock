package com.common.redission.lock.aspect.annotation;

public enum FallbackPolicy {
    /**
     * 락 획득 실패 혹은 서킷 오픈 시 즉시 예외(LockAcquireException) 발생
     * 결제 등 데이터 정합성이 극도로 중요한 로직에 권장
     */
    FAIL_FAST,

    /**
     * 서킷 오픈 시 락을 생략하고 실제 비즈니스 로직을 강제 실행(Fail-Safe/Bypass)
     * 기존 kgp-redission-lock의 기본 동작. 가용성이 락 정합성보다 우선할 때 권장
     */
    BYPASS
}
