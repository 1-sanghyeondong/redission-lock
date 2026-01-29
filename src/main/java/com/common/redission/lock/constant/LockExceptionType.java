package com.common.redission.lock.constant;

import lombok.Getter;

@Getter
public enum LockExceptionType {
    ACQUIRE_FAILED("Lock 획득을 실패하였습니다"),
    RELEASE_FAILED("Lock 해제를 실패하였습니다"),
    SYSTEM_ERROR("시스템 문제로 인한 Lock 구성을 실패했습니다"),
    NO_LOCKABLE_OBJECT("LockKey 를 구성할 수 없습니다"),
    NO_LOCKABLE_PARAMETERS("LockKey 를 구성할 수 없습니다");

    private final String message;

    LockExceptionType(String message) {
        this.message = message;
    }
}