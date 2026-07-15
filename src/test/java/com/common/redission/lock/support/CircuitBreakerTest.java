package com.common.redission.lock.support;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.LinkedList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class CircuitBreakerTest {

    private CircuitBreaker circuitBreaker;

    @BeforeEach
    void setUp() {
        circuitBreaker = new CircuitBreaker();
    }

    private CircuitBreaker.State getState() {
        AtomicReference<CircuitBreaker.State> stateRef = 
            (AtomicReference<CircuitBreaker.State>) ReflectionTestUtils.getField(circuitBreaker, "state");
        return stateRef.get();
    }

    private void setState(CircuitBreaker.State state) {
        AtomicReference<CircuitBreaker.State> stateRef = 
            (AtomicReference<CircuitBreaker.State>) ReflectionTestUtils.getField(circuitBreaker, "state");
        stateRef.set(state);
    }

    private int getConsecutiveOpenCount() {
        AtomicInteger count = (AtomicInteger) ReflectionTestUtils.getField(circuitBreaker, "consecutiveOpenCount");
        return count.get();
    }

    private void setConsecutiveOpenCount(int value) {
        AtomicInteger count = (AtomicInteger) ReflectionTestUtils.getField(circuitBreaker, "consecutiveOpenCount");
        count.set(value);
    }

    private void setLastStateChangeTime(long timeMs) {
        AtomicLong lastStateChangeTime = (AtomicLong) ReflectionTestUtils.getField(circuitBreaker, "lastStateChangeTime");
        lastStateChangeTime.set(timeMs);
    }

    private void setProbeThread(Thread thread) {
        AtomicReference<Thread> probeThread = (AtomicReference<Thread>) ReflectionTestUtils.getField(circuitBreaker, "probeThread");
        probeThread.set(thread);
    }

    @Test
    @DisplayName("서킷 브레이커 초기 상태 검증")
    void testInitialStateClosed() {
        assertThat(getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    @DisplayName("CLOSED 상태에서 호출 가능 여부 검증")
    void testAllowRequestInClosedState() {
        assertThat(circuitBreaker.allowRequest()).isTrue();
    }

    @Test
    @DisplayName("CLOSED 상태에서 성공 호출 기록 검증")
    void testRecordSuccessInClosedState() {
        circuitBreaker.recordSuccess();
        LinkedList<Boolean> results = (LinkedList<Boolean>) ReflectionTestUtils.getField(circuitBreaker, "results");
        assertThat(results).hasSize(1).contains(true);
    }

    @Test
    @DisplayName("실패 1회 발생 시 CLOSED 상태 유지 검증")
    void testRecordFailureOnceClosedState() {
        circuitBreaker.recordFailure();
        assertThat(getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    @DisplayName("실패 3회 발생 시 CLOSED 상태 유지 검증")
    void testRecordFailureThreeTimesClosedState() {
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        assertThat(getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    @DisplayName("실패 4회 발생 시 OPEN 상태로 전이 검증")
    void testRecordFailureFourTimesTransitionsToOpen() {
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        assertThat(getState()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(getConsecutiveOpenCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("슬라이딩 윈도우 내 실패율 80% 도달 시 OPEN 상태 전이 검증")
    void testFailureThresholdInSlidingWindow() {
        circuitBreaker.recordFailure();
        circuitBreaker.recordSuccess();
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        assertThat(getState()).isEqualTo(CircuitBreaker.State.OPEN);
    }

    @Test
    @DisplayName("윈도우 크기를 넘어서는 성공 호출로 실패율이 하락하면 CLOSED 유지")
    void testSuccessPushesOutFailure() {
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        circuitBreaker.recordSuccess();
        circuitBreaker.recordSuccess();
        circuitBreaker.recordSuccess();
        circuitBreaker.recordSuccess();
        assertThat(getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    @DisplayName("OPEN 상태에서 호출 가능 여부 검증")
    void testAllowRequestInOpenState() {
        setState(CircuitBreaker.State.OPEN);
        setLastStateChangeTime(System.currentTimeMillis());
        assertThat(circuitBreaker.allowRequest()).isFalse();
    }

    @Test
    @DisplayName("OPEN 상태에서 복구 쿨다운 시간 경과 후 HALF_OPEN 상태 전이 검증")
    void testCooldownElapsedTransitionsToHalfOpen() {
        setState(CircuitBreaker.State.OPEN);
        setConsecutiveOpenCount(1);
        long tenMinAgo = System.currentTimeMillis() - (10 * 60 * 1000 + 1000);
        setLastStateChangeTime(tenMinAgo);

        assertTrue(circuitBreaker.allowRequest());
        assertThat(getState()).isEqualTo(CircuitBreaker.State.HALF_OPEN);
    }

    @Test
    @DisplayName("OPEN 상태에서 실패 기록은 상태와 카운트에 영향이 없는지 검증")
    void testRecordFailureIgnoredInOpenState() {
        setState(CircuitBreaker.State.OPEN);
        setConsecutiveOpenCount(1);
        circuitBreaker.recordFailure();
        assertThat(getConsecutiveOpenCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("OPEN 상태에서 성공 기록은 상태에 영향이 없는지 검증")
    void testRecordSuccessIgnoredInOpenState() {
        setState(CircuitBreaker.State.OPEN);
        setConsecutiveOpenCount(1);
        circuitBreaker.recordSuccess();
        assertThat(getState()).isEqualTo(CircuitBreaker.State.OPEN);
    }

    @Test
    @DisplayName("서킷 오픈 횟수(consecutiveOpenCount) 증가 검증")
    void testConsecutiveOpenCountIncreases() {
        assertThat(getConsecutiveOpenCount()).isEqualTo(0);
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        assertThat(getState()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(getConsecutiveOpenCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("복구 쿨다운 경과 전에는 계속해서 호출이 차단되는지 검증")
    void testCooldownNotElapsedAllowRequestRepeatedlyFalse() {
        setState(CircuitBreaker.State.OPEN);
        setConsecutiveOpenCount(1);
        setLastStateChangeTime(System.currentTimeMillis() - 5000);

        assertThat(circuitBreaker.allowRequest()).isFalse();
        assertThat(circuitBreaker.allowRequest()).isFalse();
        assertThat(getState()).isEqualTo(CircuitBreaker.State.OPEN);
    }

    @Test
    @DisplayName("OPEN 상태 전이 시 상태 변경 시각 업데이트 검증")
    void testLastStateChangeTimeUpdatedOnOpen() {
        long before = System.currentTimeMillis();
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        circuitBreaker.recordFailure();
        long after = System.currentTimeMillis();

        AtomicLong lastStateChangeTime = (AtomicLong) ReflectionTestUtils.getField(circuitBreaker, "lastStateChangeTime");
        assertThat(lastStateChangeTime.get()).isBetween(before, after);
    }

    @Test
    @DisplayName("HALF_OPEN 상태에서 첫 번째 요청의 진입을 허용하는지 검증")
    void testHalfOpenAllowsOnlyFirstProbe() {
        setState(CircuitBreaker.State.HALF_OPEN);
        setProbeThread(null);

        assertTrue(circuitBreaker.allowRequest());
    }

    @Test
    @DisplayName("HALF_OPEN 상태에서 진행 중인 요청이 있다면 후속 요청은 차단되는지 검증")
    void testHalfOpenRejectsSecondRequestWhileProbeRunning() throws Exception {
        setState(CircuitBreaker.State.HALF_OPEN);
        setProbeThread(null);

        assertTrue(circuitBreaker.allowRequest());

        final boolean[] secondResult = new boolean[1];
        Thread t2 = new Thread(() -> {
            secondResult[0] = circuitBreaker.allowRequest();
        });
        t2.start();
        t2.join();

        assertFalse(secondResult[0]);
    }

    @Test
    @DisplayName("HALF_OPEN 상태에서 검증 성공 시 CLOSED로 복구 검증")
    void testHalfOpenProbeSuccessTransitionsToClosed() {
        setState(CircuitBreaker.State.HALF_OPEN);
        setProbeThread(Thread.currentThread());
        setConsecutiveOpenCount(1);

        circuitBreaker.recordSuccess();

        assertThat(getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    @DisplayName("HALF_OPEN 검증 성공 시 연속 오픈 횟수 초기화 검증")
    void testHalfOpenProbeSuccessResetsConsecutiveOpenCount() {
        setState(CircuitBreaker.State.HALF_OPEN);
        setProbeThread(Thread.currentThread());
        setConsecutiveOpenCount(3);

        circuitBreaker.recordSuccess();

        assertThat(getConsecutiveOpenCount()).isEqualTo(0);
    }

    @Test
    @DisplayName("HALF_OPEN 검증 성공 시 윈도우 기록 초기화 검증")
    void testHalfOpenProbeSuccessClearsResults() {
        setState(CircuitBreaker.State.HALF_OPEN);
        setProbeThread(Thread.currentThread());
        LinkedList<Boolean> results = (LinkedList<Boolean>) ReflectionTestUtils.getField(circuitBreaker, "results");
        results.add(false);

        circuitBreaker.recordSuccess();

        assertThat(results).isEmpty();
    }

    @Test
    @DisplayName("HALF_OPEN 상태에서 검증 실패 시 다시 OPEN 상태로 회귀 검증")
    void testHalfOpenProbeFailureTransitionsToOpen() {
        setState(CircuitBreaker.State.HALF_OPEN);
        setProbeThread(Thread.currentThread());
        setConsecutiveOpenCount(1);

        circuitBreaker.recordFailure();

        assertThat(getState()).isEqualTo(CircuitBreaker.State.OPEN);
    }

    @Test
    @DisplayName("HALF_OPEN 검증 실패 시 연속 오픈 횟수 증가 검증")
    void testHalfOpenProbeFailureIncrementsConsecutiveOpenCount() {
        setState(CircuitBreaker.State.HALF_OPEN);
        setProbeThread(Thread.currentThread());
        setConsecutiveOpenCount(1);

        circuitBreaker.recordFailure();

        assertThat(getConsecutiveOpenCount()).isEqualTo(2);
    }

    @Test
    @DisplayName("HALF_OPEN 상태에서 검증 스레드가 아닌 다른 스레드의 성공 호출 무시 검증")
    void testHalfOpenNonProbeThreadRecordSuccessIgnored() throws Exception {
        setState(CircuitBreaker.State.HALF_OPEN);
        setProbeThread(Thread.currentThread());

        final boolean[] run = new boolean[1];
        Thread nonProbe = new Thread(() -> {
            circuitBreaker.recordSuccess();
            run[0] = true;
        });
        nonProbe.start();
        nonProbe.join();

        assertThat(getState()).isEqualTo(CircuitBreaker.State.HALF_OPEN);
    }

    @Test
    @DisplayName("누적 오픈 횟수가 1일 때 복구 쿨다운 시간(10분) 검증")
    void testCooldownOneOpenCount() {
        setState(CircuitBreaker.State.OPEN);
        setConsecutiveOpenCount(1);
        setLastStateChangeTime(System.currentTimeMillis());

        long elapsed = 10 * 60 * 1000 - 1000;
        setLastStateChangeTime(System.currentTimeMillis() - elapsed);
        assertFalse(circuitBreaker.allowRequest());

        setLastStateChangeTime(System.currentTimeMillis() - (10 * 60 * 1000 + 1000));
        assertTrue(circuitBreaker.allowRequest());
    }

    @Test
    @DisplayName("누적 오픈 횟수가 2일 때 지수 백오프 복구 쿨다운 시간(20분) 검증")
    void testCooldownTwoOpenCount() {
        setState(CircuitBreaker.State.OPEN);
        setConsecutiveOpenCount(2);

        long elapsed = 20 * 60 * 1000 - 1000;
        setLastStateChangeTime(System.currentTimeMillis() - elapsed);
        assertFalse(circuitBreaker.allowRequest());

        setLastStateChangeTime(System.currentTimeMillis() - (20 * 60 * 1000 + 1000));
        assertTrue(circuitBreaker.allowRequest());
    }

    @Test
    @DisplayName("누적 오픈 횟수가 3일 때 지수 백오프 복구 쿨다운 시간(40분) 검증")
    void testCooldownThreeOpenCount() {
        setState(CircuitBreaker.State.OPEN);
        setConsecutiveOpenCount(3);

        long elapsed = 40 * 60 * 1000 - 1000;
        setLastStateChangeTime(System.currentTimeMillis() - elapsed);
        assertFalse(circuitBreaker.allowRequest());

        setLastStateChangeTime(System.currentTimeMillis() - (40 * 60 * 1000 + 1000));
        assertTrue(circuitBreaker.allowRequest());
    }

    @Test
    @DisplayName("지수 백오프 복구 쿨다운의 상한선(1시간) 설정 검증")
    void testCooldownMaxLimit() {
        setState(CircuitBreaker.State.OPEN);
        setConsecutiveOpenCount(10);

        long elapsed = 60 * 60 * 1000 - 1000;
        setLastStateChangeTime(System.currentTimeMillis() - elapsed);
        assertFalse(circuitBreaker.allowRequest());

        setLastStateChangeTime(System.currentTimeMillis() - (60 * 60 * 1000 + 1000));
        assertTrue(circuitBreaker.allowRequest());
    }

    @Test
    @DisplayName("수행 시간이 500ms 이하면 성공으로 기록 검증")
    void testRecordUnderThresholdSuccess() {
        circuitBreaker.record(300);
        LinkedList<Boolean> results = (LinkedList<Boolean>) ReflectionTestUtils.getField(circuitBreaker, "results");
        assertThat(results).containsExactly(true);
    }

    @Test
    @DisplayName("수행 시간이 500ms 초과면 실패로 기록 검증")
    void testRecordOverThresholdFailure() {
        circuitBreaker.record(501);
        LinkedList<Boolean> results = (LinkedList<Boolean>) ReflectionTestUtils.getField(circuitBreaker, "results");
        assertThat(results).containsExactly(false);
    }

    @Test
    @DisplayName("수행 시간이 정확히 500ms면 성공으로 기록 검증")
    void testRecordExactlyThresholdSuccess() {
        circuitBreaker.record(500);
        LinkedList<Boolean> results = (LinkedList<Boolean>) ReflectionTestUtils.getField(circuitBreaker, "results");
        assertThat(results).containsExactly(true);
    }
}
