# Disruptors 1.1.0 설계: P1 개선 적용

| 항목 | 내용 |
|---|---|
| 작성일 | 2026-12-04 |
| 근거 | [ANALYSIS_REPORT.md](ANALYSIS_REPORT.md) §6 P1 (U1, U2, U4, U6, U9 및 pom 정리) |
| 대상 버전 | `1.0.1` → `1.1.0` (공개 API 추가, Spring 사용 경로의 시작/종료 시점 변경) |
| 범위 | P1 6개 항목 + 모든 클래스·메서드 한글 Description. P2 이하(핸들러 인스턴스 분리, Clearing 일관화, 스레드 이름, 비블로킹 발행 등)는 **포함하지 않는다.** |

---

## 1. 변경 항목 요약

| # | 항목 | 해결하는 문제 | 변경 파일 |
|---|---|---|---|
| 1 | 예외 처리기 | U1: 핸들러 예외 1건으로 처리 스레드가 종료되고 생산자가 영구 대기함 | `LoggingExceptionHandler` (신규), `Stream` |
| 2 | 수명주기 | U2: Spring 종료와 무관하게 동작하고, JVM 종료 시 유실됨 | `StreamManager` (`SmartLifecycle`), `Stream`, `StreamBuilder` |
| 3 | `application.yaml` 삭제 | U4: 소비자의 `spring.application.name` 오염 | `src/main/resources/application.yaml` |
| 4 | pom 정리 | Spring 5.3 compile 전이, 미사용 `commons-pool2`, 인코딩 미지정 | `pom.xml` |
| 5 | 설정 검증 | U6: 잘못된 값에 키 이름 없는 실패, `list.size=0` 통과 | `StreamAutoConfiguration`, `Stream`, `StreamManager`, `WaitStrategyType` |
| 6 | 대기 전략 선택 | U9: `SleepingWaitStrategy` 고정 (Windows에서 체인 처리량 1/25) | `WaitStrategyType` (신규), `StreamBuilder`, `Stream` |

---

## 2. 설정 키

| 키 | 필수 | 기본값 | 검증 | 신규 |
|---|---|---|---|---|
| `LMAX.list.size` | O | - | `>= 1` | |
| `LMAX.buffer.multiplier` | O | - | 2의 거듭제곱, `1 ~ 1048576` (버퍼 = 1024 × m, int 범위 내) | |
| `LMAX.wait.strategy` | | `sleeping` | `sleeping` \| `blocking` \| `lite-blocking` \| `yielding` (대소문자·`_` 허용) | O |
| `LMAX.shutdown.timeout.ms` | | `10000` | `>= 0` | O |

- 새 키는 기존 키와 같은 `LMAX.<대상>.<속성>` 형식을 따른다. 환경 변수로는 `LMAX_WAIT_STRATEGY`, `LMAX_SHUTDOWN_TIMEOUT_MS`로 지정할 수 있다 (Spring `SystemEnvironmentPropertySource` 규칙).
- `LMAX.wait.strategy`의 기본값은 **기존 동작 호환을 위해 `sleeping`을 유지**한다. Windows 배포 서비스는 `blocking`을 지정하도록 README에서 권장한다 (근거: 보고서 §4.6, §4.8).
- 검증 실패 메시지는 **영문 + 키 이름**으로 작성한다. Windows 콘솔(MS949)에서 한글 로그가 깨지는 것을 피하기 위해서다. 예: `LMAX.buffer.multiplier must be a power of 2 in [1, 1048576], but was 3`

---

## 3. 상세 설계

### 3.1 예외 처리기 (`LoggingExceptionHandler`, package-private)

- 각 `Stream`의 Disruptor에 `setDefaultExceptionHandler()`로 등록한다. Stream 하나에 처리기 하나이며, 그 Stream의 모든 처리 스레드(H개 + Clearing)가 공유한다. 따라서 카운터와 상태는 `AtomicLong`으로 관리한다.
- `handleEventException()`은 **예외를 다시 던지지 않는다.** 그러면 `BatchEventProcessor`가 해당 sequence를 처리 완료로 표시하고 다음 이벤트로 넘어간다.
  - 예외가 난 이벤트는 **그 핸들러에서만 건너뛰어진다.** 체인의 다음 단계 핸들러에는 그대로 전달된다 (Disruptor 동작).
- 로그 폭주 방지: 첫 예외는 즉시 스택 트레이스와 함께 ERROR로 남긴다. 그 뒤에는 **10초에 1회**만 남기고, 그 사이에 생략한 건수를 함께 기록한다. 이벤트 내용(payload)은 로그에 남기지 않는다.
- `onStart` / `onShutdown` 예외는 드물기 때문에 매번 ERROR로 남긴다.
- 누적 건수는 `Stream.getExceptionCount()`로 노출한다.
- 로거는 Spring이 이미 제공하는 Commons Logging API(`org.apache.commons.logging`)를 쓴다. Spring 6는 `spring-jcl`, Spring 7은 `commons-logging` 1.3에서 제공하므로 **새 의존성이 없다.** 실제 출력은 소비자의 로깅 시스템(Logback 등)으로 연결된다.

### 3.2 수명주기

**Stream**

| 메서드 | 동작 |
|---|---|
| `Stream(handlers, multiplier)` (기존) | **기존처럼 생성 즉시 시작한다** (호환). 대기 전략은 `SLEEPING` |
| `Stream(handlers, multiplier, waitStrategy, autoStart)` (신규) | `autoStart=false`이면 `start()`를 호출해야 처리가 시작된다. 시작 전에 발행된 이벤트는 링버퍼에 쌓였다가 시작 후 처리된다 |
| `start()` (신규) | 한 번만 동작한다. 다시 호출해도 무시한다. 정지한 뒤에 호출하면 `IllegalStateException` (Disruptor는 재시작할 수 없음) |
| `stop(timeout, unit)` (신규) | ① 새 발행을 거부한다 → ② 체인 마지막 처리기의 sequence(최소 gating sequence)가 cursor에 도달할 때까지 1ms 간격으로 확인하며 최대 `timeout` 대기 → ③ `disruptor.halt()` → ④ 처리 완료가 확인되지 않은 건수(`cursor - 최소 gating sequence`)를 반환하고, 0보다 크면 WARN 로그 |
| `stop()` (기존) | `stop(10초)`에 위임한다. **기존에는 무기한 대기했다** (동작 변경) |
| `publishInitialEvent()` | 정지가 시작된 뒤에 호출하면 `IllegalStateException`. 블로킹되는 것보다 명시적으로 실패하는 편이 낫다고 판단했다 (임의 Drop 금지) |

- **②를 `Disruptor.shutdown(timeout)`으로 구현하지 않은 이유 (구현 중 검증에서 발견):** Disruptor는 아직 RUNNING 상태가 아닌 처리기(스레드가 막 시작되어 `run()`에 들어가기 전)를 backlog 계산에서 제외한다. 그래서 `start()` 직후에 `shutdown()`을 호출하면 **이벤트를 하나도 처리하지 않고** 반환한다. 이어서 `halt()`가 호출되면 처리기는 시작하자마자 끝난다. 처음 구현에서는 `new Stream(h, 1)` → 100건 발행 → `stop()`에서 처리 0/100이 재현됐다. 처리기 상태와 무관한 gating sequence로 판단하면 이 경쟁 상태가 없다 (수정 후 20회 반복 모두 100/100).
- 같은 이유로, 처리기가 어떤 이유로 죽어 있으면 ②가 끝나지 않고 timeout까지 기다린 뒤 미처리 건수를 WARN으로 남긴다. Disruptor의 `shutdown()`은 이 경우 조용히 반환한다 (보고서 §4.3).
- **timeout 초과 시의 한계:** `halt()`를 해도 처리 스레드는 **진행 중이던 배치를 끝까지 처리**한다. Disruptor의 기본 배치 상한은 없으므로 배치는 최대 링버퍼 크기까지 커진다. 그래서 컨텍스트가 닫힌 뒤에도 핸들러가 잠시 호출될 수 있다. 또 처리기는 배치가 끝날 때만 진행 위치를 기록하므로, ④의 건수는 **상한값**이다 (검증: timeout 100ms에서 WARN 1000건, 실제로는 close 후에도 처리 계속). 로그 문구도 "not confirmed as processed"로 정했다. 배치 상한(`BatchEventProcessorBuilder.setMaxBatchSize`)은 프로세서 생성 방식을 바꿔야 하므로 P2 이후로 둔다.

**StreamManager → `SmartLifecycle`**

| 항목 | 값 / 동작 |
|---|---|
| phase | `SmartLifecycle.DEFAULT_PHASE - 4096`. Spring Boot 웹 서버(`-2048`), graceful shutdown(`-1024`), 기본 phase 리스너 컨테이너보다 **먼저 시작하고 나중에 종료**한다. 즉 생산자가 먼저 멈춘 뒤 drain한다 |
| `start()` | 모든 Stream을 `start()`한다. 컨텍스트 refresh가 끝나는 시점에 호출되므로, 기동 도중 실패해도 스레드가 남지 않는다 |
| `stop()` | ① **모든 Stream의 발행을 먼저 차단**한다 → ② 공유 마감 시각(`now + shutdownTimeoutMs`)까지 각 Stream을 순서대로 `stop(남은 시간)`한다 → ③ 합계 미처리 건수를 로그로 남긴다. Stream들은 병렬로 drain되므로 전체 소요 시간은 S × timeout이 아니라 **최대 timeout**이다 |
| `isRunning()` | `start()` 이후 `stop()` 전까지 `true` |
| 생성자 | 기존 `StreamManager(Stream[])`은 timeout 10초로 위임한다. 신규 `StreamManager(Stream[], long shutdownTimeoutMs)`. 배열이 `null`이거나 비어 있으면 `IllegalArgumentException` |

- `getNextStream()`은 더 이상 `null`을 반환하지 않는다. 생성자에서 빈 배열을 거부하기 때문이다.

**StreamBuilder**

- `build()`는 **시작하지 않은 Stream**을 반환한다 (`autoStart=false`). 시작은 `StreamManager`의 수명주기가 맡는다 (동작 변경).
- 생성자에서 `multiplier`를 검증해서, 잘못된 값은 bean을 생성하는 시점에 실패하게 한다.

### 3.3 대기 전략 (`WaitStrategyType`, public enum)

| 값 | 설정 문자열 | 비고 |
|---|---|---|
| `SLEEPING` | `sleeping` | 기본값. 기존 동작과 같다 |
| `BLOCKING` | `blocking` | Windows 권장. 유휴 CPU 약 0, 체인 처리량 4.86 M ev/s (보고서 I5) |
| `LITE_BLOCKING` | `lite-blocking` | Disruptor 문서상 *experimental* (lock elision 정확성 미증명) |
| `YIELDING` | `yielding` | 유휴 상태에서도 스레드당 코어 1개 사용 (보고서 I2: 8스레드 → 7.97코어) |

- `create()`는 호출할 때마다 새 인스턴스를 만든다. `BlockingWaitStrategy`는 인스턴스마다 mutex를 가지므로 Disruptor 사이에서 공유하면 안 된다.

### 3.4 설정 검증 위치

| 값 | 검증 위치 | 이유 |
|---|---|---|
| `LMAX.list.size` | `StreamAutoConfiguration.streamArray()` | 설정 키를 아는 곳. `StreamManager` 생성자도 빈 배열을 거부한다 |
| `LMAX.buffer.multiplier` | `Stream.bufferSizeOf()` (`StreamBuilder` 생성자와 `Stream` 생성자에서 호출) | Stream을 직접 생성하는 경로에서도 같은 검증을 받게 한다 |
| `LMAX.wait.strategy` | `WaitStrategyType.from()` | 문자열 파싱과 검증을 한 곳에서 처리 |
| `LMAX.shutdown.timeout.ms` | `StreamManager` 생성자 | 값을 쓰는 곳 |

### 3.5 pom

| 항목 | 변경 |
|---|---|
| `version` | `1.0.1` → `1.1.0` |
| `spring-beans`, `spring-context` | `5.3.34` compile → **`6.1.11` provided** (`spring.version` 속성). 소비자의 최저 라인(Boot 3.3.x)에 맞춘다. 사용하는 API(`@Configuration`, `@Bean`, `@Value`, `SmartLifecycle`, Commons Logging)는 5.3~7.0에 모두 존재한다 |
| `commons-pool2` | 삭제 (미사용) |
| `project.build.sourceEncoding` | `UTF-8` 추가. 소스에 한글 주석이 들어가므로 Windows 기본 인코딩(MS949)으로 컴파일되는 것을 막는다 |

---

## 4. 호환성 영향

| 사용 방식 | 영향 |
|---|---|
| Spring 설정(`@Import(StreamAutoConfiguration.class)`) | 소비자 코드 변경 없음. Disruptor 스레드 시작이 bean 생성 시점에서 **컨텍스트 refresh 완료 시점**으로 바뀐다. 그 전에 발행한 이벤트는 버퍼에 쌓였다가 시작 후 처리된다. 단, refresh 도중 **같은 스레드에서 버퍼 크기 이상을 발행하면** 시작 전이라 영구 대기하므로, 발행은 refresh 이후에 해야 한다 (README 제약에 명시) |
| `new Stream(handlers, m)` 직접 생성 | 동작 변경 없음 (즉시 시작). `stop()`만 무기한 대기 → 10초 제한으로 바뀐다 |
| `new StreamBuilder(...).build()` 직접 사용 | 반환된 Stream은 시작되지 않은 상태이므로 `start()`를 호출해야 한다 |
| `StreamManager.getNextStream()` | `null`을 반환하지 않는다 (빈 배열은 생성자에서 거부) |
| 컨텍스트 `stop()` 후 `start()` | 지원하지 않는다 (`IllegalStateException`) |
| `application.yaml`에 의존하던 소비자 | 앱 이름이 원래 값(없으면 미설정)으로 돌아온다 |

---

## 5. 검증 계획

| 검증 | 방법 | 기대 결과 |
|---|---|---|
| 빌드 | `mvnw -o package` (로컬 캐시만 사용) | 성공 |
| 예외 처리 | 10번째 이벤트에서 예외 → 3000건 발행 | 3000건 모두 발행되고, 핸들러가 3000건을 처리하고, 예외 카운트 1, 로그 1건 |
| 로그 폭주 방지 | 모든 이벤트에서 예외 (10만 건) | 카운트 100,000, ERROR 로그 1~2건 |
| 종료 drain | 1ms 핸들러, 1,000건 발행 직후 `close()` | 처리 1,000 / 미처리 0, close 후 스레드 0 |
| JVM 종료 | ExitLoss (shutdown hook) | 유실 0 |
| 종료 타임아웃 | timeout 100ms + 느린 핸들러 | 미처리 건수 > 0 반환·로그, 정지 후 발행은 `IllegalStateException` |
| 설정 검증 | `multiplier=3`, `list.size=0`, `wait.strategy=foo`, `timeout=-1` | 키 이름이 포함된 메시지로 기동 실패 |
| 대기 전략 | `LMAX.wait.strategy=blocking` | 실제로 `BlockingWaitStrategy`가 적용되고, 체인 처리량이 보고서 I5 수준 |
| 회귀 | 기존 하네스 `Verify`, `Perf` (I4 library 행) | 기능 동일, 처리량이 편차 범위 안 |
| Spring 7 | 7.0.9로 컴파일·실행 | 위와 동일 |

---

## 6. 검증 결과 (2026-12-04)

환경: 분석 보고서와 같은 머신 (Windows 11, Core Ultra 5 125H, OpenJDK 17.0.19). 검증 대상은 `mvnw -o clean package`로 만든 `target/Disruptors-1.1.0.jar`. 재현: `Agent_Generated\verify\run.ps1`

### 6.1 빌드

| 항목 | 결과 |
|---|---|
| `mvnw -o clean package` (로컬 캐시만 사용, Spring 6.1.11 provided) | 성공. jar에 `application.yaml` 없음 |
| `javadoc -Xdoclint:all,-missing` (9개 클래스) | 오류·경고 0 (Lombok 생성 메서드를 `{@link}`로 참조한 1건을 `{@code}`로 수정한 뒤) |

### 6.2 기능 (`VerifyP1`, Spring 6.2.19 / 7.0.9 모두 23/23 PASS)

| 항목 | 결과 |
|---|---|
| U1 예외 후 계속 처리 | 10번째 이벤트에서 예외 → 3000/3000 처리, 생산자 정상 종료, `getExceptionCount()=1`, ERROR 로그 1건 |
| U1 로그 폭주 방지 | 10만 건 모두 예외 → 카운트 100,000, ERROR 로그 **1건** (약 1.4~2.2초 구간) |
| U2 종료 drain | 1,000건 발행 직후 `close()` → **1000/1000 처리 후 반환** (약 2.1초), 처리 스레드 종료, 이후 발행은 `IllegalStateException` |
| U2 JVM 종료 | `ExitLossP1` 3회 모두 **유실 0건** (1.0.1: 853~862건 유실) |
| U2 종료 timeout | timeout 100ms → `close()` 104ms에 반환, WARN "up to 1000 events were not confirmed as processed", close 후 500ms 동안 293건 추가 처리 (§3.2 한계와 일치) |
| U2 start 직후 stop 경쟁 | 20회 반복 모두 100/100 처리 |
| U6 설정 검증 | `multiplier=3·0·2097152`, `list.size=0`, `wait.strategy=foo`, `timeout=-1` 모두 키 이름이 포함된 `IllegalArgumentException`으로 기동 실패. `' Lite_Blocking '`은 허용 |
| U9 대기 전략 | `blocking` 설정 시 Stream마다 서로 다른 `BlockingWaitStrategy` 인스턴스 적용. 미설정 시 `SleepingWaitStrategy` (기존과 동일) |
| 수명주기 | refresh 후 `isRunning()=true`, 스레드 9개(3 × (2+1)), phase `2147479551`. `context.stop()` 후 스레드 0개, 다시 `start()`하면 "cannot be restarted" |
| 기존 생성자 | `new Stream(h, 1)`은 즉시 시작 (기존과 동일) |
| U4 yaml | 1.1.0 jar로 `YamlLeak` c1(`application.properties`만 있는 소비자) → `spring.application.name = null` (1.0.1: `Disruptors`) |

### 6.3 기존 시나리오 (`Verify`, 1.1.0 jar로 실행)

| 시나리오 | 1.0.1 | 1.1.0 |
|---|---|---|
| A 핸들러 공유 | lost update 발생, close 후 스레드 12개 생존 | lost update 그대로 (**P2 범위**), close 후 스레드 **0개** |
| B H=1 Clearing 없음 | 100/100 슬롯 참조 | 그대로 (P2 범위) |
| C 예외 1건 | 1024/3000에서 생산자 영구 대기 | **3000/3000** 발행·처리 |
| D close | close 시 처리 0, 이후 계속 처리 | **close 시 1000/1000**, 이후 스레드 0 |
| E 설정 검증 | 메시지에 키 없음, `list.size=0` 통과 | 키 이름 포함, `list.size=0` 거부. 키 누락은 순수 Spring 컨텍스트에서 여전히 `NumberFormatException: "${LMAX.list.size}"` (Spring Boot에서는 "Could not resolve placeholder 'LMAX.list.size'") |
| F 제네릭 T / G 분배 편향 | - | 그대로 (P2/P3 범위) |

### 6.4 성능

**대기 전략별 처리량** (`PerfP1`, 생산자 4개 × 500,000건, noop 핸들러, 3회 median, M ev/s)

| 구성 | `sleeping` | `blocking` |
|---|---|---|
| S=1 H=3 multiplier=16 | 0.50 | **3.80** |
| S=4 H=3 multiplier=16 | 1.40 | **9.41** |
| S=4 H=1 multiplier=16 | **15.83** | 7.10 |

- 체인(H>1)에서는 `blocking`이 6.7~7.6배 빠르다.
- 단일 핸들러 고처리량에서는 `sleeping`이 더 빠르다 (`blocking`은 발행할 때마다 소비자를 깨우는 signal 비용이 있음).
- 따라서 README는 "Windows 권장 = `blocking`"으로 안내하되, **기본값은 `sleeping`을 유지**했다. 실제 부하로 측정해 선택하도록 안내한다.

**1.0.1 vs 1.1.0 회귀** (`PerfAB`, 공통 API만 사용, 7회 median, 두 버전을 번갈아 2라운드, M ev/s)

| 구성 (`sleeping`) | 1.0.1 r1 / r2 | 1.1.0 r1 / r2 |
|---|---|---|
| S=4 H=1 m=16 | 16.03 / 13.85 | 14.40 / 15.12 |
| S=1 H=1 m=16 | 4.11 / 9.66 | 7.26 / 9.67 |
| S=4 H=3 m=16 | 1.39 / 1.51 | 1.44 / 1.43 |

발행 경로에 추가된 것은 volatile 읽기 1회(`accepting`)입니다. 위 측정에서 두 버전의 차이는 실행 간 편차(같은 버전에서도 최대 2배) 안에 있어 **측정 가능한 회귀는 없었습니다.** S=1 H=1은 링버퍼가 찰 때 생기는 15.6ms 대기 때문에 편차가 커서 비교에 적합하지 않습니다.

### 6.5 미검증

- Spring Boot 4.x `SpringApplication` 환경에서의 수명주기 동작 (Spring Framework 7.0.9 `AnnotationConfigApplicationContext`로만 확인)
- Spring Boot 웹 서버·메시지 리스너와 함께 기동·종료할 때의 실제 phase 순서 (phase 값만 확인)
- Linux, 장시간 운영, 실제 핸들러 부하
- Nexus 배포 (`deploy`) — 수행하지 않음
