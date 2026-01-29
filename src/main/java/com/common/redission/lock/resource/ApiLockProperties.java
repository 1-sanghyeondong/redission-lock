package com.common.redission.lock.resource;

import com.common.redission.lock.aspect.annotation.ApiLock;

public record ApiLockProperties(
        int timeoutInMillis,
        int retry,
        boolean autoRelease,
        String customLockKeyPrefix
) {
    public static ApiLockProperties of(ApiLock apiLock) {
        return new ApiLockProperties(
                apiLock.timeoutInMillis(),
                apiLock.retry(),
                apiLock.autoRelease(),
                apiLock.customLockKeyPrefix()
        );
    }
}
