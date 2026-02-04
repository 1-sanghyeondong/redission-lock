package com.common.redission.lock.support;

import lombok.extern.slf4j.Slf4j;

import java.util.LinkedList;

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
     * 포기하기 전 회로가 연속으로 열릴 수 있는 최대 횟수
     * 회로가 열리고 복구되었다가 즉시 다시 열리는 상황이 {N}번 연속 발생하면 FORCE_OPEN 전환
     */
    private static final int MAX_CONSECUTIVE_OPENS = 3;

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

    private enum State {
        /**
         * 정상 작동 상태. 요청이 허용
         */
        CLOSED,
        /**
         * 회로가 차단된 상태. {@link #RECOVERY_TIMEOUT_MS} 동안 요청이 차단/우회
         */
        OPEN,
        /**
         * 회로가 영구적으로 차단된 상태. 요청이 무기한 차단
         * (이 메모리 기반 구현에서는) 수동 개입이나 재시작이 필요
         */
        FORCE_OPEN
    }

    /**
     * 현재 회로 차단기 상태. 기본값은 CLOSED
     */
    private State state = State.CLOSED;

    /**
     * 회로가 마지막으로 OPEN 상태로 전환된 타임스탬프(ms)
     * 복구 타임아웃이 지났는지 계산하는데 사용
     */
    private long lastOpenTime = 0;

    /**
     * 전체 시스템 복구 없이 회로가 연속으로 열린 횟수를 카운트
     * FORCE_OPEN 로직을 발동시키는 데 사용
     */
    private int consecutiveOpenCount = 0;

    /**
     * 요청이 Redis 로 진행되도록 허용해야 하는지 확인
     * Aspect 에서 호출하는 진입점
     *
     * @return 요청이 진행되어야 하면 true (회로 CLOSED 또는 복구 중), 우회해야 하면 false (회로
     *         OPEN/FORCE_OPEN)
     */
    public synchronized boolean allowRequest() {
        // 회로가 강제로 열려있다면 즉시 거부
        if (state == State.FORCE_OPEN) {
            return false;
        }

        // 회로가 현재 열려있다면 (일시적 우회)
        if (state == State.OPEN) {
            long now = System.currentTimeMillis();
            // 오픈된 이후 복구 타임아웃이 지났는지 확인
            if (now - lastOpenTime > RECOVERY_TIMEOUT_MS) {
                // 시간이 지난 경우 (단순화된 Half-Open 로직)
                // 상태를 CLOSED 재설정하여 이 요청이 연결을 시도하도록 허용
                // 만약 실패하면 recordFailure() 가 호출되어 즉시 다시 차단
                resetToClosed();
                return true;
            }
            // 아직 타임아웃이 지나지 않았으므로 계속 우회
            return false;
        }

        // 회로가 닫혀있으므로(CLOSED) 요청을 허용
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
        if (state == State.FORCE_OPEN) {
            return;
        }

        if (consecutiveOpenCount > 0) {
            consecutiveOpenCount = 0;
        }

        addResult(true);
    }

    public synchronized void recordFailure() {
        if (state == State.FORCE_OPEN) {
            return;
        }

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
        if (state != State.CLOSED)
            return;

        long failureCount = results.stream().filter(r -> !r).count();

        if (failureCount >= FAILURE_THRESHOLD_COUNT) {
            openCircuit();
        }
    }

    /**
     * 회로를 OPEN 또는 FORCE_OPEN 상태로 전환
     */
    private void openCircuit() {
        // 연속 개방 카운트를 증가
        consecutiveOpenCount++;
        long now = System.currentTimeMillis();

        // 최대 연속 개방 횟수에 도달했는지 확인
        if (consecutiveOpenCount >= MAX_CONSECUTIVE_OPENS) {
            // 너무 많은 재시도 실패, FORCE_OPEN 모드로 전환
            state = State.FORCE_OPEN;
            // 요청된 대로 강제 개방 시 ERROR 로그 기록
            log.error("FORCE OPEN | 연속 개방 횟수가 {}회에 도달했어요. 모든 요청이 무기한 우회됩니다.", consecutiveOpenCount);
        } else {
            // 일시적인 OPEN 상태로 전환
            state = State.OPEN;
            lastOpenTime = now;
            log.warn("OPEN | 최근 실패 임계값 초과. {}ms 동안 Redis 우회. 연속 개방 횟수: {}", RECOVERY_TIMEOUT_MS, consecutiveOpenCount);
        }
    }

    /**
     * 회로를 다시 CLOSED 상태로 재설정
     * 새로운 시작을 위해 기록을 제거
     */
    private void resetToClosed() {
        log.info("복구 시간 경과. CLOSED 상태로 재설정하고 기록을 초기화할게요");
        state = State.CLOSED;
        results.clear();
    }
}
