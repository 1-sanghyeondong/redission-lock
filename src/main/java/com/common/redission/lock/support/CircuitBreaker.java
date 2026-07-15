package com.common.redission.lock.support;

import lombok.extern.slf4j.Slf4j;

import java.util.LinkedList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 실패율이 임계값을 초과하면 회로를 열어 Redis 를 우회하게 하여 연쇄 장애를 방지하고 시스템이 복구될 수 있도록 함
 *
 * 주요 기능:
 * - 슬라이딩 윈도우: 최근 N개의 요청 결과를 추적
 * - 실패 임계값: 요청의 X%가 실패하면 회로를 개방
 * - 복구 타임아웃: 대기 시간(cooldown)이 지난 후 자동으로 재시도를 허용
 * - 강제 개방: 반복적인 실패가 발생하면 회로를 영구적으로 열어 진동(oscillation) 현상을 방지
 */
@Slf4j
public class CircuitBreaker {

    /**
     * 결과를 추적하기 위한 슬라이딩 윈도우의 크기
     * 최근 {N}개의 요청 이력을 유지
     */
    private static final int WINDOW_SIZE = 5;

    /**
     * 복구를 시도하기 전 대기 시간(밀리초)
     * 회로가 열리면(OPEN) {N}분 동안 기다린 후 요청을 다시 허용
     */
    private static final long RECOVERY_TIMEOUT_MS = 10 * 60 * 1000L; // 10 minutes

    /**
     * 회로를 열리게 하는 윈도우 내 실패 횟수
     * {@link #WINDOW_SIZE}개 요청 중 {N}개 실패 = 실패율.
     */
    private static final int FAILURE_THRESHOLD_COUNT = 4;

    /**
     * 느린 응답으로 간주할 임계값(ms)
     * Redis 응답이 이 시간(500ms)을 초과하면 실패로 기록
     */
    private static final long SLOW_CALL_THRESHOLD_MS = 500L;

    /**
     * 최근 {@link #WINDOW_SIZE} 요청의 결과를 저장하는 연결 리스트
     * true = 성공, false = 실패
     */
    private final LinkedList<Boolean> results = new LinkedList<>();

    enum State {
        /**
         * 정상 작동 상태. 요청이 허용
         */
        CLOSED,
        /**
         * 회로가 차단된 상태. {@link #RECOVERY_TIMEOUT_MS} 동안 요청이 차단/우회
         */
        OPEN,
        /**
         * 복구를 테스트하기 위해 소수의 트래픽(단일 요청)만 진입 허용하는 상태
         */
        HALF_OPEN
    }

    /**
     * 현재 회로 차단기 상태. 기본값은 CLOSED
     */
    private final AtomicReference<State> state = new AtomicReference<>(State.CLOSED);

    /**
     * 회로가 마지막으로 상태가 전환된 타임스탬프(ms)
     * 복구 타임아웃이 지났는지 계산하는데 사용
     */
    private final AtomicLong lastStateChangeTime = new AtomicLong(0);

    /**
     * 전체 시스템 복구 없이 회로가 연속으로 열린 횟수를 카운트
     */
    private final AtomicInteger consecutiveOpenCount = new AtomicInteger(0);

    /**
     * HALF_OPEN 상태에서 검증(Probe) 요청을 수행 중인 스레드
     */
    private final AtomicReference<Thread> probeThread = new AtomicReference<>(null);

    /**
     * 요청이 Redis 로 진행되도록 허용해야 하는지 확인
     * Aspect 에서 호출하는 진입점
     *
     * @return 요청이 진행되어야 하면 true (회로 CLOSED 또는 복구 중), 우회해야 하면 false (회로 OPEN)
     */
    public synchronized boolean allowRequest() {
        State current = state.get();

        if (current == State.OPEN) {
            long now = System.currentTimeMillis();
            long count = consecutiveOpenCount.get();
            // 지수 백오프 계산: 10분 * 2^(count - 1), 상한선 60분 (1시간)
            long backoffFactor = 1L << (count - 1);
            long cooldownMs = 10 * backoffFactor * 60 * 1000L;
            long maxCooldownMs = 60 * 60 * 1000L;
            if (cooldownMs > maxCooldownMs) {
                cooldownMs = maxCooldownMs;
            }

            if (now - lastStateChangeTime.get() > cooldownMs) {
                // HALF_OPEN 상태로 전이
                state.set(State.HALF_OPEN);
                probeThread.set(Thread.currentThread());
                lastStateChangeTime.set(now);
                log.info("OPEN -> HALF_OPEN 전이. 검증 스레드: {}", Thread.currentThread().getName());
                return true;
            }
            return false;
        }

        if (current == State.HALF_OPEN) {
            Thread currentThread = Thread.currentThread();
            Thread activeProbe = probeThread.get();
            if (activeProbe == null) {
                if (probeThread.compareAndSet(null, currentThread)) {
                    log.info("HALF_OPEN 상태에서 새로운 검증 스레드 지정: {}", currentThread.getName());
                    return true;
                }
                return false;
            }
            return activeProbe == currentThread;
        }

        return true;
    }

    /**
     * 요청 수행 시간(ms)을 기반으로 성공/실패를 기록
     * 시간이 임계값을 초과하면 실패로 그렇지 않으면 성공으로 기록
     *
     * @param elapsedMs 작업 소요 시간 (밀리초)
     */
    public synchronized void record(long elapsedMs) {
        if (elapsedMs > SLOW_CALL_THRESHOLD_MS) {
            log.warn("느린 응답 감지: {}ms (임계값: {}ms). 실패로 기록", elapsedMs, SLOW_CALL_THRESHOLD_MS);
            recordFailure();
        } else {
            recordSuccess();
        }
    }

    public synchronized void recordSuccess() {
        State current = state.get();
        if (current == State.OPEN) {
            return;
        }

        if (current == State.HALF_OPEN) {
            if (probeThread.get() != Thread.currentThread()) {
                log.debug("HALF_OPEN 상태에서 비검증 스레드의 성공 호출 무시");
                return;
            }
            // HALF_OPEN 검증 성공 -> CLOSED 상태로 복구
            state.set(State.CLOSED);
            consecutiveOpenCount.set(0);
            results.clear();
            probeThread.set(null);
            lastStateChangeTime.set(System.currentTimeMillis());
            log.info("HALF_OPEN -> CLOSED 복구 완료. 연속 오픈 횟수 및 윈도우 기록 초기화");
            return;
        }

        // CLOSED 상태
        addResult(true);
    }

    public synchronized void recordFailure() {
        State current = state.get();
        if (current == State.OPEN) {
            return;
        }

        if (current == State.HALF_OPEN) {
            if (probeThread.get() != Thread.currentThread()) {
                log.debug("HALF_OPEN 상태에서 비검증 스레드의 실패 호출 무시");
                return;
            }
            // HALF_OPEN 검증 실패 -> 다시 OPEN 상태로 회귀
            state.set(State.OPEN);
            consecutiveOpenCount.incrementAndGet();
            probeThread.set(null);
            lastStateChangeTime.set(System.currentTimeMillis());
            log.warn("HALF_OPEN -> OPEN 회귀. 연속 오픈 횟수: {}", consecutiveOpenCount.get());
            return;
        }

        // CLOSED 상태
        addResult(false);
        checkCircuit();
    }

    private void addResult(boolean success) {
        if (results.size() >= WINDOW_SIZE) {
            results.removeFirst();
        }
        results.add(success);
    }

    private void checkCircuit() {
        if (state.get() != State.CLOSED) {
            return;
        }

        long failureCount = results.stream().filter(r -> !r).count();
        if (failureCount >= FAILURE_THRESHOLD_COUNT) {
            openCircuit();
        }
    }

    private void openCircuit() {
        state.set(State.OPEN);
        consecutiveOpenCount.incrementAndGet();
        lastStateChangeTime.set(System.currentTimeMillis());
        log.warn("CLOSED -> OPEN 전이. 최근 실패 임계값 초과. 연속 개방 횟수: {}", consecutiveOpenCount.get());
    }
}
