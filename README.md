# Disruptors
Spring 에서의 LMAX Disruptor 환경 구성용 패키지입니다.

설정 키 몇 개로 Spring 애플리케이션에 "독립 Disruptor 여러 개(Stream) + 순차 핸들러 체인" 파이프라인을 구성합니다.

- 현재 버전: `1.1.0` (변경 내역은 아래 [1.1.0 변경 사항](#110-변경-사항) 참고)
- 구조 분석: [Agent_Generated/ANALYSIS_REPORT.md](Agent_Generated/ANALYSIS_REPORT.md)
- 1.1.0 설계: [Agent_Generated/DESIGN_P1.md](Agent_Generated/DESIGN_P1.md)

## 주요 기능

- `LMAX.list.size`개의 독립 Disruptor(Stream)를 만들고, 생산자 스레드별 round-robin으로 발행 대상을 나눔
- 핸들러 목록을 `h0 → h1 → … → h(n-1)` 순차 체인으로 연결 (핸들러마다 전용 처리 스레드 1개)
- 핸들러가 2개 이상이면 체인 끝에서 이벤트 데이터 참조를 해제 (GC 보존 기간 단축)
- 핸들러 예외는 로그(10초당 1회)와 카운터로 기록하고 처리를 계속함
- Spring 수명주기 연동: 컨텍스트 refresh가 끝날 때 시작하고, 종료할 때 남은 이벤트를 처리한 뒤 정지
- 대기 전략 선택 (`sleeping` / `blocking` / `lite-blocking` / `yielding`)

## 사용 방법

### 1. 의존성

```xml
<dependency>
    <groupId>com.resourcebox</groupId>
    <artifactId>Disruptors</artifactId>
    <version>1.1.0</version>
</dependency>
```

Spring(`spring-context`)은 `provided`입니다. 소비 애플리케이션(Spring Boot 등)이 제공하는 버전을 사용합니다.

### 2. 핸들러와 설정 등록

```java
@Configuration
@Import(StreamAutoConfiguration.class)
public class RecordsStreamConfig {

    // 실행 순서대로 나열합니다. List bean 하나로 공급하면 리스트 순서가 그대로 체인 순서가 됩니다.
    @Bean
    public List<Handler<byte[]>> handlers() {
        return List.of(new DecodeHandler(), new StoreHandler());
    }
}

public class StoreHandler extends Handler<byte[]> {
    @Override
    protected void process(Event<byte[]> event) {
        byte[] data = event.getData();
        // 비즈니스 로직
    }
}
```

`StreamAutoConfiguration`을 `new`로 만들어 `@Bean`으로 등록할 필요는 없습니다. `@Import`만 하면 됩니다.

### 3. 설정 (`application.properties`)

```properties
LMAX.list.size=4
LMAX.buffer.multiplier=16
# Windows 배포 서비스는 blocking 권장 (아래 "대기 전략 선택" 참고)
LMAX.wait.strategy=blocking
LMAX.shutdown.timeout.ms=10000
```

| 키 | 필수 | 기본값 | 허용 값 | 설명 |
|---|---|---|---|---|
| `LMAX.list.size` | O | - | 1 이상 | Stream(독립 Disruptor) 개수 |
| `LMAX.buffer.multiplier` | O | - | 2의 거듭제곱, 1 ~ 1048576 | 링버퍼 크기 = 1024 × 값 |
| `LMAX.wait.strategy` | | `sleeping` | `sleeping`, `blocking`, `lite-blocking`, `yielding` (대소문자·`_` 무관) | 소비 스레드 대기 전략 |
| `LMAX.shutdown.timeout.ms` | | `10000` | 0 이상 | 종료 시 남은 이벤트 처리를 기다리는 최대 시간 (모든 Stream 공유) |

- 잘못된 값이면 기동할 때 키 이름이 포함된 `IllegalArgumentException`으로 실패합니다.
  예: `LMAX.buffer.multiplier must be a power of 2 in [1, 1048576], but was 3`
- 환경 변수로도 지정할 수 있습니다: `LMAX_LIST_SIZE`, `LMAX_BUFFER_MULTIPLIER`, `LMAX_WAIT_STRATEGY`, `LMAX_SHUTDOWN_TIMEOUT_MS`

### 4. 발행

```java
@Service
public class Receiver {
    private final StreamManager<byte[]> streamManager;

    public Receiver(StreamManager<byte[]> streamManager) {
        this.streamManager = streamManager;
    }

    public void onMessage(byte[] data) {
        // 발행한 data는 체인 처리가 끝날 때까지 변경하면 안 됩니다.
        streamManager.getNextStream().publishInitialEvent(data);
    }
}
```

- 링버퍼가 가득 차면 발행은 빈 슬롯이 생길 때까지 **대기**합니다 (비블로킹 발행 API는 없음).
- 컨텍스트 종료가 시작된 뒤의 발행은 `IllegalStateException`으로 거부됩니다.
- 핸들러 예외 누적 건수는 `Stream.getExceptionCount()`로 확인할 수 있습니다.

## 대기 전략 선택

Windows 11에서 측정한 결과입니다 (상세: 분석 보고서 §4.6, §4.8). Windows에서는 `LockSupport.parkNanos()`가 요청 값과 관계없이 약 15.6ms 단위로 잠들기 때문에 `sleeping`의 지연이 길어집니다.

| 전략 | 유휴 CPU (8스레드) | 간헐 이벤트 지연 p50 / p99 (H=1) | 체인(H=3) 처리량 | 권장 |
|---|---|---|---|---|
| `sleeping` (기본) | 0.006코어 | 0.13ms / 16.3ms | 0.46 M ev/s | 기존 동작 호환용 |
| `blocking` | 0.003코어 | 0.07ms / 1.42ms | 4.86 M ev/s | **Windows 권장** |
| `lite-blocking` | 0.000코어 | 0.06ms / 0.32ms | - | Disruptor 문서상 experimental |
| `yielding` | **7.97코어** | 0.02ms / 2.29ms | 7.94 M ev/s | 소비 스레드 수만큼 전용 코어가 있을 때만 |

링버퍼가 가득 차면 생산자는 대기 전략과 관계없이 약 15.6ms 단위(Windows)로 멈춥니다. 측정 결과 버퍼 1024(`multiplier=1`)에서는 0.26 M ev/s, 16384(`multiplier=16`)에서는 10.3 M ev/s였습니다. **`LMAX.buffer.multiplier`는 16 이상**에서 시작해, 실제 부하로 잔여 용량(`Stream.getRingBuffer().remainingCapacity()`)을 확인하며 조정하는 것을 권장합니다.

## 수명주기

| 시점 | 동작 |
|---|---|
| 컨텍스트 refresh 완료 | `StreamManager`(`SmartLifecycle`, phase = `DEFAULT_PHASE - 4096`)가 모든 Stream의 처리 스레드를 시작 |
| 컨텍스트 종료 (shutdown hook 포함) | ① 모든 Stream의 발행 차단 → ② `LMAX.shutdown.timeout.ms`까지 남은 이벤트 처리 → ③ 처리 스레드 정지 → ④ 처리 완료가 확인되지 않은 건수가 있으면 WARN |

- phase가 웹 서버(`DEFAULT_PHASE - 2048`)와 기본 phase 리스너보다 작으므로, 생산자보다 먼저 시작하고 나중에 정지합니다.
- 시간이 초과되면 처리 스레드는 진행 중인 배치(최대 링버퍼 크기)를 끝까지 처리한 뒤 끝납니다. 그래서 컨텍스트가 닫힌 뒤에도 핸들러가 잠시 호출될 수 있고, WARN의 건수는 상한값입니다.

## 제약 사항

- **핸들러 인스턴스 공유:** 모든 Stream이 같은 Handler 인스턴스를 사용합니다. `LMAX.list.size`가 2 이상이면 핸들러 하나가 여러 스레드에서 동시에 호출되므로, 핸들러는 상태가 없거나 thread-safe해야 합니다 (Kryo 같은 thread-unsafe 객체를 필드로 두지 말 것).
- **컨텍스트당 파이프라인 1개:** `StreamAutoConfiguration<T>`의 `T`를 Spring이 해석하지 못하므로, 컨텍스트의 모든 `Handler` bean이 한 체인에 연결됩니다. 핸들러를 개별 bean으로 등록하면 `@Order` 순서를 따릅니다.
- **순서 보장 없음:** 한 생산자의 이벤트가 여러 Stream으로 나뉘므로 발행 순서(키별 순서 포함)가 보장되지 않습니다. 순서가 필요하면 `LMAX.list.size=1`을 사용합니다.
- **핸들러 1개일 때 참조 유지:** 핸들러가 1개이면 데이터 참조 해제(Clearing)가 붙지 않아, 처리된 데이터를 슬롯이 재사용될 때까지 링버퍼가 참조합니다.
- **재시작 불가:** 컨텍스트를 `stop()`한 뒤 다시 `start()`하면 `IllegalStateException`이 발생합니다 (Disruptor 제약).
- **refresh 중 대량 발행 금지:** 처리 스레드는 refresh가 끝날 때 시작합니다. 그 전에 같은 스레드에서 링버퍼 크기 이상을 발행하면 영구 대기하므로, 발행은 refresh 이후(예: `ApplicationReadyEvent`)에 시작합니다.
- **Log4j2 Async Logger와 함께 쓸 때:** Disruptor 4.x를 지원하는 Log4j2 2.23.0 이상이 필요합니다.

## 주요 의존성

| 패키지 | 버전 | Scope | 용도 |
|---|---|---|---|
| `com.lmax:disruptor` | 4.0.0 | compile | 링버퍼, 이벤트 처리기 |
| `org.springframework:spring-context` | 6.1.11 (컴파일 기준) | provided | `@Configuration`, `SmartLifecycle`, Commons Logging API |
| `org.springframework:spring-beans` | 6.1.11 (컴파일 기준) | provided | `@Value` |
| `org.projectlombok:lombok` | 1.18.30 | provided | getter/setter 생성 |

로그는 Spring이 제공하는 Commons Logging API(`org.apache.commons.logging`)로 남기며, 소비 애플리케이션의 로깅 시스템(Logback 등)으로 출력됩니다. Spring Framework 6.2.19, 7.0.9 런타임에서 동작을 확인했습니다.

## 빌드 및 검증

```powershell
.\mvnw.cmd -o package
```

```powershell
powershell -ExecutionPolicy Bypass -File Agent_Generated\verify\run.ps1 -SkipPerf
```

- 단위 테스트(`src/test`)는 아직 없습니다. `Agent_Generated/verify/`의 검증 하네스가 로컬 Maven 캐시 jar만으로 라이브러리를 빌드하고 시나리오를 실행합니다 (`VerifyP1`: 1.1.0 동작 확인 23개 항목).
- 배포: `distributionManagement`의 Nexus(`nexus`)로 `.\mvnw.cmd deploy`

## 1.1.0 변경 사항

| 구분 | 내용 |
|---|---|
| 추가 | `LoggingExceptionHandler`: 핸들러 예외 시 로그(10초당 1회) + 카운터, 처리 계속 (기존: 처리 스레드 종료 → 생산자 영구 대기) |
| 추가 | `StreamManager`가 `SmartLifecycle` 구현: 시작은 refresh 완료 시, 종료 시 drain 후 정지 |
| 추가 | `WaitStrategyType`, 설정 `LMAX.wait.strategy`, `LMAX.shutdown.timeout.ms` |
| 추가 | `Stream.start()`, `Stream.stop(long, TimeUnit)`, `Stream.getExceptionCount()`, 신규 생성자 |
| 추가 | 설정 검증 (키 이름 포함 메시지) |
| 변경 | `StreamBuilder.build()`는 시작하지 않은 Stream을 반환 (시작은 `StreamManager` 담당) |
| 변경 | `Stream.stop()`: 무기한 대기 → 최대 10초 |
| 변경 | `StreamManager.getNextStream()`은 `null`을 반환하지 않음 (빈 배열은 생성자에서 거부) |
| 변경 | Spring 의존성 `5.3.34` compile → `6.1.11` provided |
| 삭제 | `src/main/resources/application.yaml` (소비자의 `spring.application.name`을 `Disruptors`로 바꾸던 문제) |
| 삭제 | 사용하지 않던 `commons-pool2` 의존성 |
| 유지 | `new Stream(handlers, multiplier)`는 기존처럼 생성 즉시 시작 (`sleeping`) |
