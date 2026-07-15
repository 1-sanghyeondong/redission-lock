package com.common.redission.lock.exception;

import com.common.redission.lock.constant.LockExceptionType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

public class LockAcquireExceptionTest {

    @Test
    @DisplayName("ACQUIRE_FAILED 예외 발생 시 메시지 문자열 검증")
    void testExceptionMessageForAcquireFailed() {
        LockAcquireException exception = new LockAcquireException(LockExceptionType.ACQUIRE_FAILED);

        assertThat(exception.getMessage()).isEqualTo("ACQUIRE_FAILED");
    }

    @Test
    @DisplayName("SYSTEM_ERROR 예외 생성 시 예외 타입 유지 검증")
    void testExceptionTypePreservation() {
        LockAcquireException exception = new LockAcquireException(LockExceptionType.SYSTEM_ERROR);

        assertThat(exception.getExceptionType()).isEqualTo(LockExceptionType.SYSTEM_ERROR);
        assertThat(exception.getExceptionType().getMessage()).isEqualTo("시스템 문제로 인한 Lock 구성을 실패했습니다");
    }

    @Test
    @DisplayName("LockAcquireException의 RuntimeException 상속 여부 검증")
    void testInheritanceFromRuntimeException() {
        LockAcquireException exception = new LockAcquireException(LockExceptionType.ACQUIRE_FAILED);

        assertThat(exception).isInstanceOf(RuntimeException.class);
    }
}
