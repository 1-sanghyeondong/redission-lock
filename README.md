#### Spring Boot 환경에서 Redis를 활용한 분산 락(Distributed Lock)을 쉽고 안전하게 구현할 수 있도록 지원하는 라이브러리

- **데이터 정합성 보장**: 분산 환경에서 동일한 자원에 대한 동시 접근을 제어하여 데이터 무결성을 보장
- **개발 생산성 향상**: 복잡한 Redis 락 구현 로직을 `@ApiLock` 어노테이션 하나로 추상화하여 비즈니스 로직에 집중

---

#### 🚀 퀵 스타트

##### 1. Gradle 의존성 추가
프로젝트의 `build.gradle` 파일에 아래 의존성을 추가하세요.

```gradle
dependencies {
    implementation 'com.common:redission-lock:0.0.1'
}
```

##### 2. application.yml 설정
Redis 연결 정보를 설정합니다.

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
    // lockKey: {prefix}-updateStatus-{userId}-{status}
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
