#### Spring Boot 환경에서 Redis를 활용한 분산 락(Distributed Lock)을 쉽고 안전하게 구현할 수 있도록 지원하는 라이브러리

- **데이터 정합성 보장**: 분산 환경에서 동일한 자원에 대한 동시 접근을 제어하여 데이터 무결성을 보장
- **개발 생산성 향상**: 복잡한 Redis 락 구현 로직을 `@ApiLock` 어노테이션 하나로 추상화하여 비즈니스 로직에 집중
- **특이사항**: 최초 부트업 할 때에는 레디스 장비 정보 반드시 연결되어야 부트업 가능. 운영 중 레디스 장비가 죽거나 네트워크 오류인 경우에는 ApiLock 기능은 동작하지 않지만 서비스는 (기존 처럼) 문제없이 운영 가능

---

#### 🚀 퀵 스타트

##### 1. Gradle 의존성 추가
프로젝트의 `build.gradle` 파일에 아래 의존성을 추가하세요.

```gradle
dependencies {
    implementation 'com.common:redission-lock:1.0.0'
}
```

##### 2. application.yml 설정
Redis 연결 정보를 설정합니다.

1) aws secret manager 를 활용한 인증/연결 방식
```yaml
aws:
  secrets-manager:
    secret-id:
      redis-auth-token: {authToken}
  redis:
    primary: {primary redis host}
    replica: {replica redis host} -- primary 로 함께 맞춰도 됌
    port: 6379
    database: {database}
```

2) 일반적인 인증/연결 방식
```yaml
spring:
  data:
    redis:
      host: {redis host}
      port: {redis port}
      password: (optional)
```

---

#### 🛠 상세 기능

##### 1. @ApiLock
메서드 레벨에서 선언적으로 분산 락을 적용합니다.

```java
@ApiLock 또는
@ApiLock(timeoutInMillis = 5000, retry = 3, bypass = false)
public void processPaymentApi(@RequestParam String orderId) {
    // ... 비즈니스 로직
}
```

| 옵션 | 설명 | 기본값 |
|---|---|---|
| `timeoutInMillis` | 락 유효 시간 (밀리초). 이 시간이 지나면 락이 자동 해제됩니다. | 120000 (2분) |
| `retry` | 락 획득 실패 시 재시도 횟수. | 3 |
| `autoRelease` | 로직 종료 후 락 자동 해제 여부. T/F 설정 가능. | true |

##### 2. @LockParam
락의 제어 단위를 명시적으로 지정할 때 사용합니다. 메서드 파라미터 중 락의 키(Key)로 사용할 값에 붙입니다.

```java
public void updateStatus(@LockParam String userId, @LockParam String status) {
    // lockKey: prefix-updateStatus-{userId}-{status}
}
```

##### 3. Lockable 인터페이스
객체 단위로 락 키를 추출해야 할 때 구현합니다.

```java
public class OrderRequest implements Lockable {
    private String orderId;

    @Override
    public String key() {
        return this.orderId;
    }
}

// 사용 예
public void process(@LockParam OrderRequest order) { ... }
```

##### 4. Http 요소를 통해서 고유값을 넘긴다면
- HttpServletRequest 를 통해서 고유값을 읽어올 수 있습니다.
- (26/02/03 기준, 활용하는 값은 playerId + appId 입니다)

```java
// 사용 예
public void process(@LockParam HttpServletRequest request) { ... }
```

##### 5. Circuit Breaker (안전 장치)
Redis 가용성에 문제가 생겼을 때 락 획득 대기 등으로 인해 서비스 전체(Tomcat ThreadPool 등)에 장애가 전파되는 것을 막기 위한 안전 장치입니다.

*   **동작 원리 (Bypass)**
    *   Redis 상태가 좋지 않다고 판단되면 `ApiLock` 기능을 일시적으로 끄고(Bypass) 비즈니스 로직을 즉시 실행합니다.
    *   이 경우 "락(Lock)" 기능은 상실되지만 서비스 "가용성(Availability)"은 유지됩니다 (Fail-Open/Fail-Safe).

*   **상태 판단 기준 (Local Memory)**
    *   **슬라이딩 윈도우**: 각 서버(인스턴스)별로 최근 **5건**의 요청 결과를 메모리에 기록합니다.
    *   **실패율 임계값**: 최근 5건 중 **4건 이상(80%)** 실패 시 Circuit을 **OPEN** 합니다.
    *   **느린 응답 (Latency)**: Redis 응답(Lock 획득 시도)이 **500ms**를 초과하면 실패로 간주합니다.
    *   **복구 (Recovery)**: Circuit이 OPEN 되면 **10분(600,000ms)** 동안 Redis 접근을 차단하고 무조건 통과시킵니다. 10분 후 재시도(Half-Open)를 허용합니다.
    *   **강제 차단 (Force Open)**: 재시도 후에도 복구되지 않고 즉시 다시 OPEN 되는 현상이 **3회 연속** 발생하면, **FORCE_OPEN** 상태가 되어 서버 재시작 전까지 영구적으로 기능을 끕니다.

*   **특이사항**
    *   **No Dependency**: Resilience4j 등 외부 라이브러리 없이 가볍게 자체 구현했습니다.
    *   **Isolation**: Redis 상태 판단 정보는 각 서버의 로컬 메모리에만 저장됩니다. 따라서 특정 서버의 네트워크 문제나 오판단이 다른 서버로 전파되지 않습니다.