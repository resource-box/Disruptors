# Disruptors 패키지 구조 분석 보고서 (성능 · 운영)

| 항목 | 내용 |
|---|---|
| 분석일 | 2026-12-04 |
| 분석 대상 | `com.resourcebox:Disruptors` `1.0.1` (커밋 `9daab9e`), `src/main/java/com/resourcebox/Disruptors/*` 7개 클래스 + `pom.xml` + `application.yaml` |
| 사용처 사례 | `MediaDriver` 저장소 AeronSubscriber, 커밋 `14a8cff`의 `RecordsStreamConfig` (같은 저장소 `3736b48`에서 제거) |
| 검토 관점 | ① Disruptor 버전 유지/변경 ② Configuration 관리 ③ Event Handler 및 Worker 스레드 구성 |
| 검증 방법 | 소스 정독, Disruptor `4.0.0` 소스(`disruptor-4.0.0-sources.jar`) 대조, Maven Central 메타데이터 확인, **로컬 Maven 캐시 jar로 라이브러리 소스를 그대로 컴파일한 검증 하네스 실행** (`Agent_Generated/verify/`. Spring 6.2.19 기준, 기능 시나리오는 7.0.9에서도 실행) |
| 측정 환경 | Windows 11 Pro 10.0.26200, Intel Core Ultra 5 125H (14코어 / 18 논리 프로세서, P/E 하이브리드), RAM 32GB, OpenJDK 17.0.19 (Microsoft), Spring Framework 6.2.19 / Spring Boot 3.5.15 |

> **후속 조치 (2026-12-04):** §6의 P1 6개 항목을 `1.1.0`에 적용했습니다 (U1, U2, U4, U6, U9 해소, pom 정리). 설계와 검증 결과는 [DESIGN_P1.md](DESIGN_P1.md), 적용 현황 요약은 §6.1에 있습니다. **이 보고서의 본문과 수치는 분석 시점의 `1.0.1` 기준입니다.**

---

## 0. 총평

이 패키지는 **설정 키 두 개(`LMAX.list.size`, `LMAX.buffer.multiplier`)만으로** Spring 애플리케이션에 "여러 개의 독립 Disruptor(샤드) + 순차 핸들러 체인"을 구성해 주는 얇은 래퍼입니다. 이벤트 객체를 미리 할당하고, 체인 끝에서 참조를 지우고(Clearing), 생산자를 여러 링버퍼로 나눠 MULTI 생산자 경합을 줄이려는 의도는 타당합니다.

다만 **정상 경로만 설계되어 있고 비정상 경로(핸들러 예외, 종료, 과부하)는 처리되지 않았습니다.** 그리고 샤딩 구조가 Disruptor의 핵심 전제인 "핸들러 하나 = 스레드 하나"를 깨뜨립니다. 모든 Stream이 **같은 Handler 인스턴스**를 공유하기 때문입니다. 검증 하네스에서 아래 현상을 모두 재현했습니다.

- 핸들러 예외 **1건**으로 처리 스레드가 종료되고, 생산자는 **영구 대기**합니다. `stop()`은 남은 이벤트를 조용히 건너뜁니다.
- Spring 컨텍스트를 닫아도 Disruptor는 멈추지 않습니다. JVM이 종료되면 링버퍼에 남아 있던 이벤트가 **유실**됩니다 (1,000건 중 약 855건).
- 라이브러리 jar에 들어 있는 `application.yaml`이 **소비 애플리케이션의 `spring.application.name`을 `Disruptors`로 바꿉니다.**

세 관점의 결론은 다음과 같습니다.

| 관점 | 결론 |
|---|---|
| ① Disruptor 버전 | **`4.0.0` 유지.** Maven Central 기준 최신 릴리스이고, 현재 코드가 쓰는 API는 3.4.x와 공통이라 버전 자체는 문제의 원인이 아닙니다. 3.4.4로 내릴 이유는 "Java 8 소비자" 또는 "Log4j2 2.23 미만의 Async Logger 동시 사용"뿐입니다. 정작 손봐야 할 것은 **같은 pom의 Spring `5.3.34` compile 의존성**과 **사용하지 않는 `commons-pool2`** 입니다. |
| ② Configuration | 키 2개 외에는 모두 하드코딩되어 있고, 기본값과 검증이 없습니다. 라이브러리 jar에 `application.yaml`이 들어 있어 소비자 설정을 오염시킵니다. 제네릭 `T`가 해석되지 않아 **컨텍스트당 파이프라인이 1개로 고정**됩니다. |
| ③ Handler / Worker | 스레드 수는 `S × H` (H>1이면 `+S`)입니다. 모든 Stream이 핸들러 인스턴스를 공유하고, 예외 처리기·수명주기·스레드 이름이 없습니다. H=1일 때만 Clearing이 빠지는 비일관성도 있습니다. 고정된 대기 전략(`SleepingWaitStrategy`)은 **Windows에서 `parkNanos`가 약 15.6ms로 동작하기 때문에** 체인(H>1)의 처리량이 1/25로 떨어지고, 버퍼가 1024이면 처리량이 0.26 M ev/s에 그칩니다 (§4.6, §4.8). |

**판단: 벤치마크나 PoC 용도로는 쓸 수 있습니다. 24시간 운영 서비스에 넣으려면 §6의 P1 항목(6개, 모두 소규모 수정)을 먼저 고쳐야 합니다.**

### 0.1 시급 항목 요약

| ID | 문제 | 운영 영향 | 재현 | 수정 규모 |
|---|---|---|---|---|
| U1 | 예외 처리기를 설정하지 않아 기본 `FatalExceptionHandler`가 동작함 → 핸들러 예외 1건이 처리 스레드를 종료시킴 | 해당 Stream이 영구 정지하고, 링버퍼가 차면 **생산자 스레드가 영구 대기**함. `stop()`은 미처리 1,024건을 무시하고 반환함 | C | 소 |
| U2 | Disruptor 수명이 Spring 수명과 분리됨 (생성자에서 `start()`, destroy 없음, 데몬 스레드) | `close()` 이후에도 핸들러가 계속 호출됨. JVM 종료 시 미처리 이벤트 **유실** (1,000건 중 853~862건) | D, ExitLoss | 소 |
| U3 | 모든 Stream이 같은 Handler 인스턴스를 공유함 | 핸들러가 S개 스레드에서 동시에 호출됨 → 상태를 가진 핸들러에서 경합 발생 (200만 건 중 **116,259건 lost update**) | A | 중 |
| U4 | 라이브러리 jar에 `application.yaml`(`spring.application.name: Disruptors`)이 포함됨 | `application.properties`를 쓰는 소비자는 앱 이름이 `Disruptors`로 바뀜 (로그·모니터링·Config 서버 식별자 오염) | YamlLeak | 1줄 (파일 삭제) |
| U5 | `StreamAutoConfiguration<T>`의 `T`가 해석되지 않음 | 타입이 다른 Handler bean이 모두 **한 체인으로 연결**되어 `ClassCastException` 발생. 컨텍스트당 파이프라인 1개로 고정 | F | 중 |
| U6 | 설정값 검증이 없음 | `multiplier=3`이면 기동 실패 (메시지에 설정 키가 없음). `list.size=0`이면 기동은 되지만 `getNextStream()`이 `null`을 반환함 | E | 소 |
| U7 | H=1이면 `ClearingEventHandler`가 붙지 않음 | 처리가 끝난 payload를 링버퍼가 계속 참조함 (64KiB × 100건 = 6.4MB가 슬롯 재사용 전까지 남음) | B | 소 |
| U8 | 스레드별 ThreadLocal round-robin으로 Stream을 선택함 | 단명 스레드 환경에서 **Stream 0으로 편중** (400건이 `[400,0,0,0]`). 키별 순서가 보장되지 않음 | G | 소 |
| U9 | 대기 전략(`Sleeping`)과 기본 버퍼(1024)가 고정됨. Windows에서는 `parkNanos(1~100ns)`가 실제로 약 15.6ms | 버퍼 1024: **0.26 M ev/s** (16384이면 10.3). H=3 체인: **0.40 M ev/s** (Blocking이면 4.86). 유휴 후 첫 이벤트 p90 16ms, 체인 p99 47ms | I1~I5 | 소 |

---

## 1. 분석 대상 구성

### 1.1 클래스 구성

| 클래스 | 역할 | 비고 |
|---|---|---|
| `Event<T>` | 링버퍼 슬롯 (`T data` 1개) | Lombok `@Getter/@Setter`. `clear()`로 참조 해제 |
| `Handler<T>` | `EventHandler<Event<T>>` 구현. `onEvent()` → `process(event)` 템플릿 | `sequence`, `endOfBatch`를 하위 클래스에 넘기지 않음. 필드 없는 `@Getter` |
| `ClearingEventHandler<T>` | 체인 끝에서 `event.clear()` | H>1일 때만 추가됨 |
| `Stream<T>` | Disruptor 1개 생성·시작. `publishInitialEvent(T)`, `hasAvailableCapacity()`, `stop()` | **생성자에서 `disruptor.start()`** 호출. 버퍼 = `1024 × multiplier`, `MULTI`, `SleepingWaitStrategy`, `DaemonThreadFactory` 고정 |
| `StreamBuilder<T>` | 같은 `handlers` 리스트로 `Stream`을 생성 | **매번 같은 Handler 인스턴스를 넘김** |
| `StreamManager<T>` | `Stream[]` 중 하나를 선택 (스레드별 ThreadLocal round-robin + 잔여 용량 확인) | 모두 가득 차면 시작 인덱스의 Stream을 반환함 (→ `next()`에서 블로킹) |
| `StreamAutoConfiguration<T>` | `@Configuration`. `StreamBuilder`, `Stream<T>[]`, `StreamManager` bean 등록 | `@Value("${LMAX.buffer.multiplier}")`, `@Value("${LMAX.list.size}")`. 자동 구성 등록 파일(`AutoConfiguration.imports`)은 없음 |

### 1.2 런타임 구조

```
 Producer 스레드들
      │  streamManager.getNextStream().publishInitialEvent(data)
      ▼
 StreamManager ── ThreadLocal<Integer> 인덱스 + hasAvailableCapacity(1) 확인
      │
      ├─ Stream[0]  Disruptor(1024×m, MULTI, Sleeping, 데몬 스레드)
      │     h0 ─▶ h1 ─▶ … ─▶ h(H-1) ─▶ Clearing      ※ Clearing은 H>1일 때만
      ├─ Stream[1]  (같은 h0…h(H-1) 인스턴스 사용)
      │     …
      └─ Stream[S-1]

 소비 스레드 수 = S × H  (+ S, H>1일 때 Clearing 스레드)
 Handler 인스턴스 1개 = S개 스레드에서 동시 호출
```

### 1.3 실제 사용 사례 (MediaDriver AeronSubscriber, 커밋 `14a8cff`)

```java
@Configuration
@Import(StreamAutoConfiguration.class)          // ① Import로 등록
public class RecordsStreamConfig {
    @Bean public List<Handler<byte[]>> handlers() { return List.of(new RecordsHandler()); }
    @Bean public StreamAutoConfiguration<byte[]> streamAutoConfiguration() { return new StreamAutoConfiguration<>(); } // ② 중복 (bean 정의 효과 없음)
}
```
```properties
# application.properties
LMAX.buffer.multiplier = 1
LMAX.list.size = 8
```

이 구성에 이 보고서의 지적 사항을 대입하면 다음과 같습니다.

- 소비 스레드는 8개(S=8, H=1)이고, 버퍼는 각각 1024입니다. H=1이므로 **Clearing이 적용되지 않습니다** (U7).
- `RecordsHandler` 인스턴스 1개가 **8개 스레드에서 동시에 호출됩니다** (U3).
- 소비자가 `application.properties`를 사용하므로 `spring.application.name`이 **`Disruptors`로 설정됩니다** (U4).
- ①과 ②를 함께 쓴 것을 보면 "어떻게 등록해야 하는지"가 문서화되어 있지 않다는 것을 알 수 있습니다 (§3.3 C3).

같은 커밋에서 실제 수신 경로는 Agrona `ManyToOneRingBuffer`로 구현되었고, `RecordsHandler.process()`는 비어 있었습니다. 즉 이 패키지가 운영 경로에서 사용된 적은 없습니다.

---

## 2. 관점 ① Disruptor 버전: 유지 vs 변경

### 2.1 현황

| 항목 | 값 | 근거 |
|---|---|---|
| 사용 버전 | `com.lmax:disruptor:4.0.0` | `pom.xml` |
| Maven Central 최신 | `<latest>`, `<release>` 모두 `4.0.0`. 메타데이터 `lastUpdated=20230929140910` | `repo1.maven.org/.../com/lmax/disruptor/maven-metadata.xml` |
| 3.x 마지막 버전 | `3.4.4` | 같은 메타데이터 |
| 4.0.0 최소 Java | 11 | 4.0.0 릴리스 노트 |

4.0.0 이후 새 릴리스는 없습니다. 따라서 "최신으로 올린다"는 선택지는 없고, **4.0.0을 유지할지 3.4.4로 내릴지**만 판단하면 됩니다.

### 2.2 현재 코드가 사용하는 Disruptor API

`Disruptor(EventFactory, int, ThreadFactory, ProducerType, WaitStrategy)`, `handleEventsWith(EventHandler...)`, `after(EventHandler...)`, `then(...)`, `start()`, `shutdown()`, `getRingBuffer()`, `RingBuffer.next()/get()/publish()/hasAvailableCapacity()`, `SleepingWaitStrategy`, `DaemonThreadFactory`, `EventHandler.onEvent(T, long, boolean)`

이 API는 모두 3.4.x와 4.0.0에 공통으로 있습니다. 4.0.0 기능(아래 표)은 **하나도 사용하지 않습니다.** 결국 지금 상태에서는 버전 선택이 기능이나 성능에 영향을 주지 않습니다. 버전을 판단하는 기준은 "앞으로 개선할 때 4.0 기능을 쓸 것인지"와 "소비자 환경과의 호환성"입니다.

> 검증: 4.0.0 + Spring 6.2.19로 컴파일·실행했습니다. 3.4.4는 로컬 캐시에 없어 **컴파일 검증을 하지 않았습니다** (API 목록 대조만 함).

### 2.3 4.0.0과 3.4.4 비교

| 항목 | 4.0.0 (현재) | 3.4.4 |
|---|---|---|
| 최소 Java | 11 | Java 8 환경 지원 |
| `WorkerPool` / `WorkHandler` (경쟁 소비자) | **제거됨** (`handleEventsWithWorkerPool` 없음. 4.0.0 소스에서 확인) | 있음 |
| 핸들러 수명주기 | `EventHandler`에 `onStart()`, `onShutdown()`, `onBatchStart(batchSize, queueDepth)`, `onTimeout()` 기본 메서드가 통합됨 | `LifecycleAware`, `BatchStartAware`, `TimeoutHandler`를 따로 구현해야 함 |
| 배치 상한 | `BatchEventProcessorBuilder.setMaxBatchSize()` | 없음 |
| 재시도 | `RewindableEventHandler` + `BatchRewindStrategy` | 없음 |
| 기본 예외 처리기 로그 | `System.Logger` (기본은 JUL로 출력) | JUL |
| JPMS | 모듈 jar | - |

### 2.4 소비자 환경과의 호환성

- **Spring Boot 기본(Logback)**: Disruptor를 쓰지 않으므로 충돌이 없습니다. 로컬 Maven 캐시에도 `log4j-core`가 없어, 현재 환경에는 해당하지 않는 것으로 보입니다.
- **Log4j2 Async Logger**: Log4j2는 2.23.0부터 Disruptor 4.x를 지원합니다 (Java 8 호환을 위해 3.x도 계속 지원). Maven은 Disruptor를 한 버전으로만 해석하므로, **Log4j2 2.23 미만의 Async Logger를 쓰는 소비자에 이 패키지(4.0.0)를 넣으면 충돌합니다.** 이 경우에는 Disruptor를 내리지 말고 Log4j2를 2.23 이상으로 올리는 것이 맞습니다.
- **Java 8 소비자**: 4.0.0을 쓸 수 없습니다. 다만 이 패키지는 이미 `--release 17`로 빌드되므로 Java 8 소비자는 처음부터 대상이 아닙니다.

### 2.5 같은 pom의 의존성 문제 (버전 검토와 함께 정리해야 할 것)

| 의존성 | 현재 | 문제 | 권장 |
|---|---|---|---|
| `spring-beans`, `spring-context` | `5.3.34`, **compile** scope | 5.3.x는 OSS 지원이 2024-08-31에 끝났습니다. 소비자는 Boot 3.3/3.5/4.1 (Spring 6.1/6.2/7.0. 로컬 캐시 기준)입니다. Boot BOM이 버전을 관리하는 소비자에서는 6.x로 덮이므로 동작합니다. 하지만 BOM이 없는 소비자는 **5.3.34와 6.x jar가 섞입니다.** | `provided` (또는 `optional`)로 바꾸고, 컴파일 기준을 소비자의 최저 라인(6.x)에 맞춤 |
| `commons-pool2` | `2.11.1`, compile | **소스에서 사용하지 않습니다.** 소비자에게 불필요한 전이 의존성이 생깁니다. | 삭제 |
| `disruptor` | `4.0.0`, compile | 없음 | 유지 |

> 참고로 로컬 캐시 기준 소비자 Boot 버전별 Spring은 3.3.2 → 6.1.11, 3.5.15 → 6.2.19, 4.1.1 → 7.0.9입니다. endoflife.date 기준으로 6.1(2025-06-30)과 6.2(2026-06-30)도 OSS 지원이 끝났습니다. 이 패키지 범위 밖이지만 소비 서비스의 업그레이드 계획에 반영해야 합니다.
>
> pom에 선언된 Spring 버전은 소비자의 BOM이 덮어쓰므로 실제 런타임 버전과 다릅니다. 이번 검증은 실제 런타임에 맞춰 Spring 6.2.19로 했습니다. pom에 선언된 5.3.34로는 빌드하지 않았습니다 (로컬 캐시에 없음).

### 2.6 결론

**`4.0.0` 유지를 권장합니다.** 다음과 같이 진행합니다.

1. 버전은 그대로 둡니다. 3.4.4로 내리면 얻는 것은 없고, 앞으로 쓸 수 있는 4.0 기능(§4 개선안의 `onStart/onShutdown`, `onBatchStart`, `maxBatchSize`)만 잃습니다.
2. README에 "Disruptor 4.x 필요. Log4j2 Async Logger를 함께 쓰면 2.23.0 이상 필요"라고 적습니다.
3. Spring 의존성을 `provided`로 바꾸고 `commons-pool2`를 삭제합니다 (pom 3줄 수정).

---

## 3. 관점 ② Configuration 관리

### 3.1 외부로 노출된 설정

| 키 | 사용 위치 | 기본값 | 검증 | 의미 |
|---|---|---|---|---|
| `LMAX.list.size` | `streamArray` bean | **없음** (없으면 기동 실패) | 없음 | Stream(독립 Disruptor) 개수 S |
| `LMAX.buffer.multiplier` | `streamBuilder` bean | **없음** | 없음 (Disruptor가 2의 거듭제곱을 검사함) | 버퍼 = `1024 × m` |

### 3.2 하드코딩된 항목

| 항목 | 현재 값 | 운영 영향 |
|---|---|---|
| 기본 버퍼 | 1024 | `m`이 2의 거듭제곱이 아니면 기동 실패. 1024 미만으로 설정할 수 없음. Windows에서 1024는 처리량 0.26 M ev/s (§4.8) |
| `ProducerType` | `MULTI` | 다중 생산자 환경에서는 맞는 값. 단일 생산자 최적화(`SINGLE`)는 쓸 수 없음 |
| `WaitStrategy` | `SleepingWaitStrategy` (retries 200, sleep 100ns) | §4.6의 Windows 측정 결과 참고. 지연과 CPU 사이의 트레이드오프를 바꿀 수 없음 |
| `ThreadFactory` | `DaemonThreadFactory.INSTANCE` | 스레드 이름이 `Thread-0`, `Thread-1`, …이라 스레드 덤프에서 식별할 수 없음. 데몬이라 JVM 종료 시 drain 없이 끊김 |
| 예외 처리기 | 지정 안 함 → `FatalExceptionHandler` | U1 |
| Clearing 정책 | H>1일 때만 | U7 |
| Stream 선택 정책 | 스레드별 round-robin | U8. 키 기반 라우팅(순서 보장)이 없음 |
| 종료 타임아웃 | 없음 (`shutdown()` 무기한) | §4.4 |

### 3.3 문제점

**C1. 검증과 기본값이 없음 (재현 E)**

| 입력 | 결과 |
|---|---|
| `multiplier=3` | 기동 실패: `IllegalArgumentException: bufferSize must be a power of 2`. 어떤 설정 키 때문인지 메시지에 나오지 않음 |
| `LMAX.list.size` 누락 | 기동 실패: `NumberFormatException: For input string: "${LMAX.list.size}"` |
| `list.size=0` | **기동 성공**. `getNextStream()`이 `null`을 반환하므로 첫 발행에서 호출부 NPE |

**C2. 라이브러리 jar에 `application.yaml` 포함 (재현 YamlLeak)**

`src/main/resources/application.yaml`(`spring.application.name: Disruptors`)이 jar 루트에 패키징됩니다. 로컬 캐시의 배포본 `Disruptors-1.0.0.jar`에도 들어 있는 것을 확인했습니다. Spring Boot는 `classpath:/application.yaml`을 클래스패스에서 **처음 발견되는 하나만** 읽습니다. 그래서 소비자에 같은 이름의 파일이 없으면 라이브러리의 파일이 적용됩니다.

| 소비자 설정 파일 | `spring.application.name` |
|---|---|
| `application.properties`만 있음 (AeronSubscriber와 같은 형태) | **`Disruptors`** ← 오염 |
| `application.yaml`에 `name: consumer-app`이 있음 | `consumer-app` |
| `application.yaml`은 있지만 `name`이 없음 | `null` (라이브러리 파일이 가려짐) |

결과가 소비자의 파일 형식에 따라 달라지므로 원인을 찾기 어려운 유형입니다. 라이브러리 jar에는 `application.*`을 넣지 않는 것이 원칙입니다.

**C3. 이름은 "AutoConfiguration"이지만 자동 구성이 아님**

`META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`가 없으므로, 소비자가 `@Import`하거나 컴포넌트 스캔 범위에 `com.resourcebox.Disruptors`를 포함해야 합니다. 소비자의 기본 패키지가 `com.resourcebox`이면 **의도하지 않게 스캔되어** 자동 등록됩니다. 기본 패키지가 `com.resourcebox.app`이면 등록되지 않습니다. `@ConditionalOnMissingBean`도 없어서 소비자가 bean 하나를 교체할 수 없습니다. 사용처 사례(§1.3)의 ①+② 중복 등록이 이 혼란을 보여 줍니다.

**C4. 제네릭 `T`가 해석되지 않음 → 컨텍스트당 파이프라인 1개 (재현 F)**

`StreamAutoConfiguration<T>`는 raw 클래스로 등록되므로 주입 지점 `List<Handler<T>>`의 `T`를 해석할 수 없습니다. 그래서 Spring은 **모든 `Handler` bean**을 주입합니다. `Handler<String>`과 `Handler<Integer>`를 각각 bean으로 등록하고 String 이벤트 1건을 발행하면, 두 핸들러가 모두 호출되고 `Integer` 핸들러에서 `ClassCastException`이 발생합니다.

핸들러를 공급하는 방식이 두 가지라는 점도 문제입니다.

| 공급 방식 | 체인 순서 |
|---|---|
| `List<Handler<T>>` bean 1개 (사용처 방식) | 리스트 순서 그대로 (결정적) |
| `Handler` bean 여러 개 | `@Order`가 없으면 등록 순서에 따름 (보장 안 됨) |

체인은 순차 실행이므로 **순서는 정확성 문제**입니다. 현재 문서에는 이 내용이 없습니다.

**C5. 기타**

- `@Value` + 대문자 접두사(`LMAX.`)를 쓰고 있어 IDE 메타데이터와 바인딩 검증이 없습니다. 환경 변수 `LMAX_LIST_SIZE`는 Spring의 `SystemEnvironmentPropertySource` 규칙으로 해석되므로 동작에는 문제가 없습니다.
- `Stream<T>[]` 배열 bean을 주입할 때 Spring은 **먼저 `Stream` 타입 bean들을 모아 배열을 만들려고 시도**하고, 없을 때만 배열 bean을 씁니다 (`DefaultListableBeanFactory.resolveMultipleBeans` 동작 기준. 하네스로 재현하지는 않음). 그래서 소비자가 `Stream` bean을 하나라도 직접 등록하면 `StreamManager`가 엉뚱한 배열을 받습니다. 구조가 취약합니다.

### 3.4 권장 구성

필요 이상의 기능은 넣지 않는다는 원칙에 따라, **현재 키는 유지하고 검증과 몇 가지 선택지만 추가**하는 안을 권장합니다.

```yaml
LMAX:
  list.size: 8                 # 기존 키 유지 (S, 1 이상)
  buffer.multiplier: 1         # 기존 키 유지 (2의 거듭제곱)
  wait-strategy: blocking      # 추가: sleeping(기본, 호환) | blocking | lite-blocking | yielding  ※ Windows는 blocking 권장 (§4.6)
  shutdown-timeout-ms: 10000   # 추가: 종료 drain 대기
  thread-name-prefix: lmax     # 추가: lmax-{stream}-{handler}
```

- 설정 값은 POJO 1개로 읽고, 기동 시 검증합니다. 실패 메시지에는 키 이름을 포함합니다 (예: `LMAX.buffer.multiplier must be a power of 2 (was 3)`).
- `src/main/resources/application.yaml`은 **삭제**합니다.
- Boot 전용 기능(`@ConfigurationProperties`, `AutoConfiguration.imports`, `@ConditionalOnMissingBean`)은 `spring-boot-autoconfigure`를 `optional`로 추가해야 쓸 수 있습니다. 소비자가 모두 Boot이므로 이득이 있습니다. 다만 의존성이 하나 늘어나므로 **선택 사항**으로 둡니다.
- 파이프라인을 여러 개 써야 한다는 요구가 확인될 때만, 이름 붙은 파이프라인 정의(`Map<String, PipelineProperties>`)로 확장합니다. 그 전까지는 "컨텍스트당 1개"를 README에 제약으로 명시합니다.

> **1.1.0 적용 결과:** 실제 키 이름은 기존 키와 같은 점(`.`) 표기로 정해 `LMAX.wait.strategy`, `LMAX.shutdown.timeout.ms`가 되었습니다 (위 예시의 `wait-strategy`, `shutdown-timeout-ms`를 대체). `@Value`로 읽으므로 키 표기를 README와 정확히 맞추는 것을 전제로 합니다 (Spring Boot relaxed binding으로 다른 표기가 인식되는지는 검증하지 않음). 설정 POJO와 `thread-name-prefix`는 P1 범위가 아니어서 적용하지 않았습니다 (`@Value` + 생성 시 검증으로 구현).

---

## 4. 관점 ③ Event Handler 및 Worker 스레드 구성

### 4.1 토폴로지와 스레드 수

| 구성 | 소비 스레드 | 비고 |
|---|---|---|
| S=8, H=1 (AeronSubscriber) | 8 | Clearing 없음 |
| S=4, H=2 (재현 A) | **12** (측정) | `S×(H+1)` |
| S=4, H=3 | 16 | 생산자 스레드를 더하면 18 논리 프로세서를 넘을 수 있음 |

모든 스레드는 데몬 스레드이고 이름이 없습니다 (`Thread-0` … `Thread-11`). 체인은 **선형**만 지원합니다. 병렬(diamond) 분기나 경쟁 소비자(WorkerPool. 4.0에서 제거됨)는 지원하지 않습니다.

### 4.2 W1. 모든 Stream이 Handler 인스턴스를 공유함 (재현 A, U3)

`StreamBuilder.build()`는 매번 같은 `handlers` 리스트로 `new Stream(...)`을 만듭니다. Disruptor는 Stream마다 따로 있지만, **핸들러 객체는 같은 인스턴스**입니다.

```
S=4, H=2, 생산자 4개 × 500,000건 = 2,000,000건
h0: 호출 스레드 4개 [Thread-0, Thread-3, Thread-6, Thread-9]  plainCounter=1,883,741  → lost update 116,259
h1: 호출 스레드 4개 [Thread-1, Thread-4, Thread-7, Thread-10] plainCounter=1,959,185  → lost update  40,815
```

Disruptor를 쓰는 주된 이유는 "핸들러 하나는 한 스레드에서만 호출되므로 상태를 락 없이 다룰 수 있다"는 점입니다. 이 구조에서는 그 전제가 S>1일 때 깨집니다. 핸들러를 thread-safe하게 만들면(락, Atomic) 그 동기화 지점에서 S개 스레드가 다시 경합합니다. 결과적으로 샤딩의 이점이 상쇄됩니다 (§4.8 I4의 shared AtomicLong 결과).

배치 버퍼, 직렬화기(Kryo는 thread-safe하지 않음), 카운터, 커넥션처럼 "상태가 있는 핸들러"를 이 패키지에 그대로 올리면 데이터가 손상됩니다.

**권장:** Stream마다 핸들러를 새로 만듭니다. 예를 들어 `List<Supplier<Handler<T>>>`나 `ObjectProvider`, prototype scope를 씁니다. 이렇게 하면 핸들러 하나는 스레드 하나에서만 호출됩니다. 이 변경은 공개 API에 영향을 주므로, 기존 `List<Handler<T>>` 방식은 "stateless 핸들러 전용"으로 남겨 호환성을 유지할 수 있습니다.

### 4.3 W2. 예외 처리 (재현 C, U1)

예외 처리기를 지정하지 않았기 때문에 Disruptor 4.0의 기본 `FatalExceptionHandler`가 동작합니다. 이 처리기는 로그를 남긴 뒤 `RuntimeException`을 다시 던집니다. 그러면 `BatchEventProcessor.run()`이 끝나고 처리 스레드가 종료됩니다.

```
buffer 1024, H=1, 10번째 이벤트에서 예외 1건
3초 후: published=1024/3000, handler thread alive=false
producer: TIMED_WAITING @ MultiProducerSequencer.next(MultiProducerSequencer.java:130)   ← parkNanos(1) 무한 루프
stop() 호출: 즉시 반환. cursor=1024, end-of-chain sequence=-1 → 처리 안 된 이벤트를 건너뜀
stop() 1초 후: producer 여전히 TIMED_WAITING (영구 대기)
```

장애는 다음 순서로 퍼집니다.

1. 예외가 발생한 핸들러의 sequence가 멈춥니다. 예외가 배치 중간에서 발생했기 때문에, 이미 처리한 9건도 처리 완료로 기록되지 않았습니다 (sequence = -1).
2. 링버퍼가 차면 `next()`를 호출한 생산자 스레드가 영구 대기합니다. 생산자가 네트워크 수신 스레드(Aeron poller 등)라면 수신 전체가 멈춥니다.
3. `stop()`(`Disruptor.shutdown()`)은 **이미 멈춘 processor를 backlog 계산에서 제외합니다** (`ConsumerRepository.hasBacklog(cursor, includeStopped=false)`). 그래서 남은 이벤트를 조용히 버리고 정상 종료한 것처럼 반환합니다.

**권장:** `disruptor.setDefaultExceptionHandler(...)`로 "로그 + 오류 카운터 + 계속 진행" 처리기를 지정합니다. 데이터를 버리는 정책은 명시적으로 문서화합니다. 재시도가 필요하면 4.0의 `RewindableEventHandler`와 `BatchRewindStrategy`를 검토합니다 (횟수 제한 필수).

### 4.4 W3. 수명주기와 종료 (재현 D, ExitLoss, U2)

| 시점 | 현재 동작 |
|---|---|
| 기동 | `Stream` **생성자 안에서** `disruptor.start()`를 호출함. bean 생성 도중에 스레드가 시작되므로, 이후 다른 bean 생성이 실패해도 스레드가 남음 |
| `context.close()` | `streamArray`(배열)와 `StreamManager`에 destroy 메서드가 없어 **아무것도 멈추지 않음**. 재현 D: close 후 500ms 동안 핸들러가 242건을 더 처리함. 이미 닫힌 DB 풀이나 소켓을 쓰는 핸들러라면 오류가 발생함 |
| JVM 종료 | 데몬 스레드라서 drain 없이 끊김. ExitLoss: 1,000건 발행 직후 종료하면 **853 / 862 / 857건 유실** (3회) |
| `stop()` | `shutdown()`은 타임아웃 없이 busy-spin합니다. 처리 스레드가 죽어 있으면 backlog를 무시하고 바로 반환합니다 (W2) |

컨텍스트를 다시 만드는 환경(테스트, DevTools 재시작)에서는 이전 Disruptor 스레드가 남아서 **스레드 누수와 클래스로더 누수**가 생깁니다. 재현 A에서도 close 후 12개 스레드가 그대로 살아 있었습니다.

**권장:** `StreamManager`(또는 Stream 묶음)가 `SmartLifecycle`을 구현하게 합니다.

- `start()`에서 Disruptor를 시작합니다. 컨텍스트 refresh가 끝난 뒤에 시작되므로 기동 중 누수가 없습니다.
- `stop()`은 "발행 차단 → `shutdown(timeout)` → 타임아웃 시 `halt()` + 미처리 건수 로그" 순서로 진행합니다.
- 종료할 때 "생산자가 먼저 멈추고 Disruptor가 나중에 멈추도록" phase를 정합니다.
- 스레드는 이름이 붙은 ThreadFactory로 만듭니다 (`lmax-{stream}-{handler}`).

### 4.5 W4. Clearing 정책 (재현 A·B, U7)

| H | Clearing | 결과 |
|---|---|---|
| 1 | **없음** | 처리 후에도 슬롯이 payload를 참조함 (64KiB × 100건 → 100슬롯, 약 6.4MB가 슬롯 재사용 전까지 남음) |
| >1 | 별도 핸들러(스레드 1개 + barrier hop 1회) | 처리 후 남은 슬롯 0 |

Clearing의 목적(큰 payload가 old gen에 오래 남는 것을 막음)은 타당합니다. 하지만 H에 따라 동작이 달라지고, H>1일 때는 이 작업을 위해 Stream마다 **스레드 1개를 더** 씁니다.

**권장:** 마지막 핸들러의 `onEvent()`가 끝나면 같은 스레드에서 `event.clear()`를 호출하도록 래핑합니다. 이렇게 하면 H와 상관없이 동작이 같고, 추가 스레드와 hop이 없습니다. 설정 하나(`clear-on-complete`, 기본 true)로 끌 수 있게 합니다.

### 4.6 W5. 대기 전략 (Windows 측정, I1~I3)

`SleepingWaitStrategy`(4.0.0 기본값: retries=200, sleep=100ns)는 빈 링버퍼를 만나면 "spin 100회 → `Thread.yield()` 100회 → `parkNanos(100)` 반복" 순서로 대기합니다. 생산자 쪽에 signal 비용이 없어 발행이 싸다는 장점이 있습니다. 하지만 **유휴 상태에서 다시 깨어나는 지연은 OS 타이머 해상도에 좌우됩니다.**

**I1. `parkNanos` 실제 대기 시간 (2,000회)**

| 호출 | 사용 위치 | p50 | p90 | p99 | max |
|---|---|---|---|---|---|
| `parkNanos(1)` | 생산자: 링버퍼가 가득 찼을 때 `MultiProducerSequencer.next()` (대기 전략과 무관) | 15.6ms | 16.7ms | 19.4ms | 34.4ms |
| `parkNanos(100)` | 소비자: `SleepingWaitStrategy` 3단계 | 15.6ms | 16.6ms | 19.2ms | 25.6ms |

요청 값(1ns, 100ns)과 상관없이 **이 머신에서는 약 15.6ms 단위로 잠듭니다.** Windows 기본 타이머 해상도(15.625ms)와 같은 값입니다. Linux는 이번에 측정하지 않았으므로, Linux에 배포한다면 따로 측정해야 합니다.

**I2. 유휴 CPU (이벤트 없음, 5초 구간)**

| 구성 | 사용 코어 |
|---|---|
| baseline (Disruptor 없음) | 0.000 |
| library S=8, H=1, Sleeping (8 스레드, AeronSubscriber 구성) | 0.006 |
| library S=4, H=3, Sleeping (16 스레드) | 0.006 |
| raw S=8, H=1, Blocking | 0.003 |
| raw S=8, H=1, LiteBlocking | 0.000 |
| raw S=8, H=1, **Yielding** | **7.971** |

Windows에서는 park가 15.6ms 단위라서 `Sleeping`의 유휴 CPU는 무시할 수준입니다. `Yielding`은 유휴 상태에서도 **스레드당 코어 1개**를 씁니다. 현재 구조처럼 스레드가 `S×H`개라면 사실상 쓸 수 없습니다.

**I3. 간헐 이벤트 지연 (약 10ms마다 1건, 300건, S=1, 생산자 1개)**

| 구성 | p50 | p90 | p99 | max |
|---|---|---|---|---|
| library H=1 Sleeping (현재) | 0.13ms | **16.0ms** | 16.3ms | 16.7ms |
| library H=3 체인 Sleeping (현재, 끝단 기준) | **15.9ms** | 31.5ms | **47.5ms** | 47.6ms |
| raw H=1 Blocking | 0.07ms | 0.13ms | 1.42ms | 2.12ms |
| raw H=1 LiteBlocking | 0.06ms | 0.11ms | 0.32ms | 5.04ms |
| raw H=1 Yielding | 0.02ms | 0.08ms | 2.29ms | 2.62ms |
| raw H=3 체인 Sleeping | 15.8ms | 31.9ms | 47.5ms | 49.4ms |
| raw H=3 체인 Blocking | 0.76ms | 7.98ms | 17.2ms | 18.9ms |
| raw H=3 체인 Yielding | 0.03ms | 0.13ms | 0.48ms | 1.13ms |

- park 중에 도착한 이벤트는 다음 타이머 tick까지 기다립니다. 그래서 H=1의 p90이 16ms입니다.
- 체인에서는 **단계마다 따로 park하므로 hop마다 최대 약 16ms가 쌓입니다.** H=3의 p99 47.5ms는 15.6ms × 3과 같습니다.
- raw로 만든 같은 토폴로지(H=3 Sleeping)의 결과가 library와 일치합니다. 하네스가 구조를 제대로 재현했다는 뜻입니다.

### 4.7 W6. Stream 선택과 Backpressure (재현 G, U8)

| 패턴 | Stream별 건수 |
|---|---|
| 단명 스레드 400개가 1건씩 발행 | **`[400, 0, 0, 0]`** |
| 고정 풀(4) × 400건 | `[101, 101, 100, 98]` |

- 인덱스가 스레드별 ThreadLocal이고 시작값이 모두 0입니다. 그래서 요청마다 스레드가 새로 생기거나(가상 스레드 포함) 한 스레드가 가끔만 발행하는 환경에서는 Stream 0으로 몰립니다.
- 한 생산자가 보낸 이벤트가 여러 Stream으로 흩어지므로 **발행 순서와 키(태그 ID 등)별 순서가 보장되지 않습니다.** 센서·태그 데이터처럼 키별 순서가 필요한 경우에는 `hash(key) % S` 라우팅이 필요합니다.
- `hasAvailableCapacity(1)`로 확인한 뒤 `next()`를 호출하기 때문에 확인 시점과 사용 시점 사이에 경합이 있습니다 (check-then-act). 모든 Stream이 가득 차면 `next()`가 `parkNanos(1)`을 반복하며 **무기한 블로킹**합니다. `tryNext()` 기반의 비블로킹 발행(실패 시 `false` 반환)이 없어서, 생산자 쪽에서 Drop, Retry, Timeout 정책을 고를 수 없습니다.

**권장:**
- 시작 인덱스를 전역 `AtomicInteger`나 `ThreadLocalRandom`으로 정합니다.
- 필요할 때만 `publish(key, data)` 키 라우팅을 추가합니다.
- `tryPublish(data)`(블로킹 없음)와 `publish(data, timeout)`을 추가합니다. 데이터 유실을 허용할지는 소비 서비스가 결정할 사항이므로, 기본 동작(블로킹)은 유지합니다.

### 4.8 처리량 (I4, I5)

조건: 생산자 4개 × 500,000건 = 200만 건, noop 핸들러, 워밍업 1회 후 3회 실행의 median. library는 `StreamManager`로 발행하고, raw는 같은 토폴로지에서 대기 전략만 바꿨습니다.

| 구성 (S, H, 버퍼, 대기 전략) | median (M ev/s) | 3회 |
|---|---|---|
| library S=1 H=1 **1024** Sleeping (AeronSubscriber와 같은 버퍼) | **0.26** | 0.20 / 0.26 / 0.76 |
| library S=1 H=1 16384 Sleeping | 10.34 | 9.00 / 10.34 / 10.76 |
| library S=4 H=1 1024 Sleeping | 9.82 | 6.38 / 9.82 / 11.81 |
| library S=4 H=1 16384 Sleeping | **17.09** | 16.02 / 17.09 / 17.84 |
| library S=1 H=3 16384 Sleeping (+Clearing, 4 스레드) | **0.40** | 0.35 / 0.40 / 0.49 |
| library S=4 H=3 16384 Sleeping (+Clearing, 16 스레드) | 1.32 | 1.32 / 1.32 / 1.50 |
| library S=4 H=1 16384 Sleeping, **공유 AtomicLong 핸들러** | 9.78 | 9.62 / 9.78 / 10.62 |
| raw S=1 H=1 1024 Sleeping / Blocking / Yielding | 0.24 / 0.09 / 0.22 | |
| raw S=1 H=1 16384 Sleeping / Blocking / Yielding | 8.45 / 5.58 / 7.45 | |
| raw S=1 H=3 16384 Sleeping / Blocking / Yielding | **0.46** / 4.86 / 7.94 | |

해석:

1. **버퍼 1024는 대기 전략과 상관없이 0.09~0.26 M ev/s입니다.** 링버퍼가 차면 생산자가 `parkNanos(1)` = 약 15.6ms 동안 멈추기 때문입니다 (I1). 버퍼를 16384로 늘리면 30~60배가 됩니다. AeronSubscriber 구성(`multiplier=1`)이 바로 이 경우입니다. S=4에서 덜 떨어지는 이유는 `StreamManager`가 가득 찬 Stream을 건너뛰어 생산자가 블로킹될 일이 줄기 때문입니다.
2. **H>1 체인과 Sleeping의 조합은 Windows에서 처리량이 무너집니다.** H=1(10.34)보다 약 25배 느립니다 (0.40). 같은 토폴로지에서 Blocking은 4.86, Yielding은 7.94이므로, 원인은 체인 구조가 아니라 **하류 단계의 15.6ms park**입니다.
3. 샤딩 효과: 버퍼 16384에서 S=4는 S=1의 1.65배입니다 (17.09 vs 10.34).
4. 공유 핸들러 비용: 핸들러에 공유 `AtomicLong` 하나만 넣어도 17.09에서 9.78로 **-43%** 떨어집니다. W1에서 말한 "샤딩 이점이 상쇄됨"을 수치로 확인한 결과입니다.
5. 실행마다 최대 3배 차이가 납니다 (P/E 하이브리드 코어 스케줄링 영향으로 추정). **절대값보다 같은 조건에서의 상대 비교로만 해석해야 합니다.**

**권장 (성능):**
- 대기 전략을 설정으로 고를 수 있게 합니다. Windows 기본값은 유휴 CPU가 0에 가깝고 지연과 처리량이 안정적인 `Blocking` 또는 `LiteBlocking`을 우선 검토합니다. `Yielding`과 `BusySpin`은 스레드 수만큼 코어를 전용으로 쓸 수 있을 때만 씁니다.
- 버퍼는 "가득 차지 않을 크기"로 잡습니다. Windows에서 링버퍼가 차는 순간 생산자는 15.6ms 단위로 멈춥니다. Stream별 `remainingCapacity`를 노출해 운영 중에 여유를 확인합니다.
- 핸들러가 가벼우면 체인 단계를 하나로 합칩니다. 단계마다 스레드와 hop, 대기 비용이 하나씩 추가됩니다.

### 4.9 W7. Handler API

- `process(Event<T>)`는 `sequence`와 `endOfBatch`를 넘기지 않습니다. 그래서 템플릿만 쓰는 핸들러는 **배치 단위 flush를 구현할 수 없습니다** (DB bulk insert, 네트워크 묶음 전송 등. Disruptor의 큰 장점 중 하나). `onEvent()`가 `public`이고 `final`이 아니라 재정의는 할 수 있지만, 그런 사용법이 문서화되어 있지 않습니다.
- 4.0의 `onBatchStart(batchSize, queueDepth)`를 쓰면 핸들러별 큐 깊이를 공짜로 관측할 수 있지만, 현재는 쓰지 않습니다.
- 공유 인스턴스(W1) 때문에 `onStart()`와 `onShutdown()`이 같은 객체에서 S번 호출됩니다. 수명주기 훅을 쓰기도 어렵습니다.
- `Handler`의 `@Getter`는 필드가 없어 아무 효과가 없습니다.

---

## 5. 장단점 요약

### 5.1 성능

| 장점 | 단점 |
|---|---|
| 이벤트 객체를 미리 할당해서 프레임워크 자체의 이벤트당 할당이 없음 (payload `T`의 할당은 생산자 몫) | 핸들러 인스턴스 공유로 S>1일 때 단일 스레드 전제가 깨짐. 동기화를 추가하면 샤딩 이점이 상쇄됨 |
| S개 링버퍼로 나눠 MULTI 생산자의 claim 경합을 분산함 (S=4에서 1.65배, I4) | 버퍼 1024에서는 링버퍼가 찰 때마다 생산자가 약 15.6ms씩 멈춤 (0.26 M ev/s, I4) |
| `SleepingWaitStrategy`는 생산자 쪽 signal 비용이 없고, Windows에서 유휴 CPU가 거의 0 (16 스레드에 0.006코어, I2) | Windows에서 유휴 후 첫 이벤트 p90 16ms, H=3 체인 p99 47ms (I3). 체인 처리량이 1/25로 떨어짐 (I4·I5). 대기 전략을 바꿀 수 없음 |
| H>1이면 Clearing이 payload 참조를 해제해 GC 보존 기간을 줄임 | H=1이면 Clearing이 없음. H>1이면 Clearing에 스레드와 hop이 하나씩 더 듦 |
| 선형 체인의 각 단계가 서로 다른 이벤트를 병렬로 처리함 (파이프라이닝) | 이벤트마다 스레드 간 hop이 H(+1)번 생김. 가벼운 핸들러에서는 처리량이 오히려 떨어짐 (I4) |
| | `endOfBatch`를 노출하지 않아 배치 flush 최적화를 쓸 수 없음 |

### 5.2 운영

| 장점 | 단점 |
|---|---|
| 설정 키 2개로 바로 쓸 수 있고, 코드가 작아(7개 클래스) 파악하기 쉬움 | 예외 1건으로 영구 정지하고 생산자가 무한 대기함 (U1) |
| 버퍼 크기가 2의 거듭제곱이 아니면 Disruptor가 기동 시점에 실패시킴 (fail-fast) | Spring 종료와 연동되지 않음. 종료 시 유실, 재시작 시 스레드 누수 (U2) |
| | 라이브러리 `application.yaml`이 소비자 설정을 오염시킴 (U4) |
| | 스레드 이름, 예외 로그 정책, 큐 깊이·오류 지표가 없어 장애를 관측하기 어려움 |
| | 컨텍스트당 파이프라인 1개, 핸들러 순서 규칙이 문서화되지 않음 (U5) |
| | 테스트가 없음 (`src/test` 없음). README가 한 줄뿐임 |

---

## 6. 개선 권고 (우선순위)

| 우선 | 항목 | 내용 | 공개 API 영향 |
|---|---|---|---|
| **P1** | 예외 처리기 | `setDefaultExceptionHandler`: 로그 + 카운터 + 계속 진행 | 없음 |
| **P1** | 수명주기 | `SmartLifecycle`로 start/stop 처리. `shutdown(timeout)` → `halt()`. 미처리 건수 로그 | 없음 (`Stream` 생성자의 자동 start 제거는 동작 변경이므로 릴리스 노트에 명시) |
| **P1** | `application.yaml` 삭제 | 라이브러리 리소스에서 제거 | 없음 (소비자 앱 이름이 원래대로 돌아옴) |
| **P1** | pom 정리 | Spring을 `provided`로 변경, `commons-pool2` 삭제, `project.build.sourceEncoding=UTF-8` 추가 | 없음 |
| **P1** | 설정 검증 | `list.size ≥ 1`, `multiplier`는 2의 거듭제곱. 실패 메시지에 키 이름 포함 | 없음 |
| **P1** | 대기 전략 선택 + 버퍼 지침 | `wait-strategy` 설정 추가 (기본값은 호환성을 위해 `sleeping` 유지). Windows 배포 서비스는 `blocking`/`lite-blocking`을 지정하고 `multiplier ≥ 16`을 README에 권장 | 설정 추가 |
| P2 | Stream별 핸들러 인스턴스 | `Supplier<Handler<T>>`/`ObjectProvider` 기반 생성. 기존 List 방식은 stateless 전용으로 유지 | 추가 API |
| P2 | Clearing 일관화 | 마지막 핸들러 뒤에서 같은 스레드가 clear. 별도 스레드 제거 | 없음 (스레드 수 감소) |
| P2 | 스레드 이름 | `thread-name-prefix` 설정 추가 (`lmax-{stream}-{handler}`) | 설정 추가 |
| P2 | 비블로킹 발행 | `tryPublish`, `publish(timeout)` | 추가 API |
| P2 | 배치 상한 (P1 적용 중 발견) | `BatchEventProcessorBuilder.setMaxBatchSize`로 배치 크기 제한. 종료 timeout 초과 시 `halt()` 이후에도 진행 중 배치(최대 링버퍼 크기)가 끝까지 처리되는 시간을 줄임 | 없음 (프로세서 생성 방식 변경) |
| P3 | Stream 선택 | 전역 카운터로 시작 인덱스 분산. 필요하면 키 라우팅 | 추가 API |
| P3 | 관측 | Stream별 `remainingCapacity`, 오류·Drop 카운터 노출 (`onBatchStart`의 `queueDepth` 활용) | 추가 API |
| P3 | 자동 구성 / 다중 파이프라인 | `AutoConfiguration.imports` + `@ConditionalOnMissingBean`. 다중 파이프라인은 요구가 확인될 때만 | 등록 방식 변경 |
| P3 | 테스트·문서 | 이 보고서의 재현 시나리오를 단위 테스트로 옮기고, README에 사용법·제약·핸들러 순서 규칙 작성 | 없음 |

P1은 모두 내부 구현, 빌드 설정, 선택 설정 추가라서 기존 소비자 코드를 고치지 않아도 됩니다.

### 6.1 P1 적용 현황 (`1.1.0`, 2026-12-04)

| 항목 | 상태 | 비고 |
|---|---|---|
| 예외 처리기 | 적용 | `LoggingExceptionHandler`: 카운트 + 10초당 ERROR 1건, payload는 기록하지 않음 |
| 수명주기 | 적용 | `StreamManager implements SmartLifecycle` (phase `DEFAULT_PHASE - 4096`), `LMAX.shutdown.timeout.ms` (기본 10000) |
| `application.yaml` 삭제 | 적용 | |
| pom 정리 | 적용 | Spring `6.1.11` `provided`, `commons-pool2` 삭제, UTF-8, 버전 `1.1.0` |
| 설정 검증 | 적용 | 4개 키 모두 키 이름을 포함한 `IllegalArgumentException` |
| 대기 전략 + 버퍼 지침 | 적용 | `LMAX.wait.strategy` (기본 `sleeping`), README에 Windows 권장값과 측정치 |

**적용 중 확인한 사항 (이 보고서의 권고와 다르게 구현한 부분):**

- **종료 drain은 `Disruptor.shutdown(timeout)`을 쓰지 않았습니다.** Disruptor는 아직 RUNNING이 아닌 처리기를 backlog에서 제외하므로, `start()` 직후 `shutdown()`을 호출하면 0건을 처리하고 반환합니다 (처음 구현에서 0/100 재현). 그래서 마지막 처리기의 gating sequence가 cursor에 도달할 때까지 기다린 뒤 `halt()`하도록 구현했습니다 (DESIGN_P1 §3.2).
- **`halt()`는 진행 중인 배치를 끝까지 처리합니다.** timeout이 지나 `halt()`를 해도 컨텍스트 종료 후 핸들러가 잠시 더 호출될 수 있고, 로그의 미확인 건수는 상한값입니다. 배치 상한은 위 표에 P2로 추가했습니다.
- **`StreamBuilder.build()`는 시작하지 않은 Stream을 반환합니다.** Spring 설정 경로에서는 `StreamManager`가 시작하므로 영향이 없지만, `StreamBuilder`를 직접 쓰는 코드는 `start()`를 호출해야 합니다. `new Stream(handlers, m)` 생성자는 기존처럼 즉시 시작합니다.

---

## 7. 검증 내역과 미검증 항목

### 7.1 실행한 검증 (`Agent_Generated/verify/`)

라이브러리 소스(`src/main/java`)는 **수정하지 않았습니다.** 로컬 Maven 캐시의 jar(Disruptor 4.0.0, Spring 6.2.19, Spring Boot 3.5.15, SnakeYAML 2.4, Lombok 1.18.30)만으로 `javac --release 17` 컴파일했고, 네트워크는 쓰지 않았습니다. 재현 방법:

```powershell
powershell -ExecutionPolicy Bypass -File Agent_Generated\verify\run.ps1
```

> `run.ps1`은 현재 `src/main/java`를 컴파일합니다. P1 적용 후(`1.1.0`)에 실행하면 C·D·E·ExitLoss·YamlLeak 결과가 아래 표와 다르게(개선되어) 나옵니다 (DESIGN_P1 §6.3). 아래 표의 `1.0.1` 결과를 다시 보려면 커밋 `9daab9e`의 소스를 체크아웃한 상태에서 실행합니다.

| ID | 시나리오 | 결과 |
|---|---|---|
| A | S=4, H=2, 200만 건: 핸들러 공유, 스레드 수, Clearing | 핸들러별 호출 스레드 4개, lost update 116,259 / 40,815, 소비 스레드 12개, close 후 12개 생존 |
| B | H=1: Clearing 여부 | 100/100 슬롯에 payload 남음 |
| C | 예외 1건 | 처리 스레드 종료, 생산자 영구 대기, `stop()`이 backlog를 무시하고 반환 |
| D | `context.close()` | close 후 핸들러가 계속 처리함 (500ms 동안 242건) |
| E | 설정 검증 | 표 §3.3 C1 |
| F | 제네릭 T | 두 타입 핸들러가 모두 연결됨, `ClassCastException` |
| G | Stream 분배 | `[400,0,0,0]` vs `[101,101,100,98]` |
| ExitLoss | JVM 종료 | 1,000건 중 853~862건 유실 (3회) |
| YamlLeak | 라이브러리 yaml | 표 §3.3 C2 |
| I1~I5 | 성능 (`Perf`, `Perf2`) | §4.6, §4.8. I2의 LiteBlocking·Yielding 행은 같은 머신에서 따로 실행해 측정함 |

### 7.2 수행하지 못한 검증

- **pom 그대로의 Maven 빌드(`mvnw package`)**: 선언된 Spring 5.3.34가 로컬 캐시에 없고, 외부 다운로드를 하지 않았습니다. (`1.1.0`에서는 Spring을 캐시에 있는 `6.1.11`로 바꿔 `mvnw -o clean package`가 성공함)
- **Disruptor 3.4.4 컴파일 확인**: 캐시에 없음. API 목록 대조만 했습니다.
- **Linux 환경 측정**: 모든 수치는 Windows 11 + 하이브리드 CPU 1대에서 측정했습니다. Linux의 `parkNanos` 해상도는 다르므로 I1~I3 수치를 그대로 옮기면 안 됩니다.
- **장시간(soak) 운영, GC·할당률, p99.9 지연**: 측정하지 않았습니다.
- **실제 핸들러 부하**: 처리량은 noop 핸들러 기준입니다. 실제 핸들러 비용이 크면 체인과 샤딩의 이득·손해 비율이 달라집니다.
- **Spring Boot 4.x 자동 구성 경로**: Spring Framework 7.0.9로 라이브러리를 컴파일하고 시나리오 A~G를 실행해 6.2.19와 같은 결과를 확인했습니다. 하지만 Spring Boot 4.x `SpringApplication`에서의 동작(YamlLeak 포함)은 확인하지 않았습니다.

### 7.3 참고 자료

- Maven Central 메타데이터: `https://repo1.maven.org/maven2/com/lmax/disruptor/maven-metadata.xml`
- LMAX Disruptor 4.0.0 릴리스 노트: `https://newreleases.io/project/github/LMAX-Exchange/disruptor/release/4.0.0`
- Log4j2 Async Logger (Disruptor 4.x 지원, 2.23.0): `https://logging.apache.org/log4j/2.x/manual/async`
- Spring Framework 지원 기간: `https://endoflife.date/spring-framework`
- Disruptor 4.0.0 소스: `SleepingWaitStrategy`, `BatchEventProcessor`, `FatalExceptionHandler`, `MultiProducerSequencer.next()`, `dsl/ConsumerRepository.hasBacklog()`
