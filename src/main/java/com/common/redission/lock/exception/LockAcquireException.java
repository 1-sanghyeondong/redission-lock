package com.common.redission.lock.exception;

import com.common.redission.lock.constant.LockExceptionType;
import lombok.Getter;

@Getter
public class LockAcquireException extends RuntimeException {
    private final LockExceptionType exceptionType;

    public LockAcquireException(LockExceptionType exceptionType) {
        super(exceptionType.name());
        this.exceptionType = exceptionType;
    }
}
