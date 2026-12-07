package com.resourcebox.Disruptors;

import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;
import lombok.Getter;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Disruptor 하나와 그 위의 순차 핸들러 체인을 묶은 처리 단위(샤드)입니다.
 *
 * <p>구성:</p>
 * <ul>
 *   <li>링버퍼 크기 = {@value #BASE_BUFFER_SIZE} × {@code bufferMultiplier}. 이벤트 객체({@link Event})는 미리 할당해 재사용합니다.</li>
 *   <li>생산자 타입은 {@link ProducerType#MULTI}입니다. 여러 스레드가 같은 Stream에 동시에 발행할 수 있습니다.</li>
 *   <li>핸들러는 {@code h0 → h1 → … → h(n-1)} 순서로 실행되며, 핸들러마다 전용 처리 스레드가 하나씩 생깁니다.
 *       핸들러가 2개 이상이면 마지막에 {@link ClearingEventHandler}가 붙어 이벤트 참조를 해제합니다.</li>
 *   <li>핸들러 예외는 {@link LoggingExceptionHandler}가 기록하고 처리를 계속합니다. 처리 스레드가 예외로 종료되지 않습니다.</li>
 * </ul>
 *
 * <p>수명주기: {@link #start()}로 처리 스레드를 시작하고, {@link #stop(long, TimeUnit)}으로 남은 이벤트를 처리한 뒤 정지합니다.
 * Disruptor는 재시작을 지원하지 않으므로 한 번 정지한 Stream은 다시 시작할 수 없습니다.
 * Spring 설정을 통해 생성된 Stream은 {@link StreamManager}가 시작과 정지를 담당합니다.</p>
 *
 * <p>주의: {@link StreamBuilder}로 만든 여러 Stream은 <b>같은 Handler 인스턴스를 공유</b>합니다.
 * 따라서 Stream이 2개 이상이면 하나의 핸들러가 여러 스레드에서 동시에 호출됩니다. 핸들러는 상태가 없거나 thread-safe해야 합니다.</p>
 *
 * @param <T> 이벤트 데이터 타입
 */
public class Stream<T> {

    private static final Log log = LogFactory.getLog(Stream.class);

    /** 링버퍼 기본 크기. 실제 크기는 이 값에 {@code bufferMultiplier}를 곱한 값입니다. */
    public static final int BASE_BUFFER_SIZE = 1024;

    /** {@code bufferMultiplier} 상한. 1024 × 2^20 = 2^30 으로 int 범위 안의 최대 2의 거듭제곱입니다. */
    public static final int MAX_BUFFER_MULTIPLIER = 1 << 20;

    /** {@link #stop()}과 {@link StreamManager}의 기본 종료 대기 시간(ms) */
    public static final long DEFAULT_SHUTDOWN_TIMEOUT_MS = 10_000L;

    private final Disruptor<Event<T>> disruptor;

    /** 이 Stream의 링버퍼. 잔여 용량 확인이나 진단용으로 노출합니다 (Lombok getter). */
    @Getter
    private final RingBuffer<Event<T>> ringBuffer;

    /** 핸들러 예외를 기록하고 처리를 계속시키는 예외 처리기 */
    private final LoggingExceptionHandler<T> exceptionHandler = new LoggingExceptionHandler<>();

    /**
     * 새 발행을 받는 중인지 여부. {@link #stop(long, TimeUnit)} 또는 {@link #rejectPublishing()} 이후 {@code false}가 됩니다.
     * 발행 경로(생산자 스레드)에서 lock 없이 읽기 때문에 volatile로 둡니다.
     */
    private volatile boolean accepting = true;

    /** Disruptor 시작 여부 ({@code this} 모니터로 보호) */
    private boolean started;

    /** 정지 여부 ({@code this} 모니터로 보호) */
    private boolean stopped;

    /**
     * 기존 생성자입니다. 대기 전략 {@link WaitStrategyType#SLEEPING}으로 Stream을 만들고 <b>즉시 시작</b>합니다 (1.0.x 동작 호환).
     *
     * @param handlers         순서대로 실행할 핸들러 목록 (1개 이상)
     * @param bufferMultiplier 링버퍼 배수. 2의 거듭제곱, 1 ~ {@value #MAX_BUFFER_MULTIPLIER}
     * @throws IllegalArgumentException 핸들러 목록이 비어 있거나 배수가 올바르지 않은 경우
     */
    public Stream(List<Handler<T>> handlers, int bufferMultiplier) {
        this(handlers, bufferMultiplier, WaitStrategyType.SLEEPING, true);
    }

    /**
     * Stream을 만듭니다.
     *
     * <p>{@code autoStart}가 {@code false}이면 {@link #start()}를 호출해야 처리가 시작됩니다.
     * 시작 전에 발행한 이벤트는 링버퍼에 쌓였다가 시작 후 처리됩니다. 단, 시작 전에 버퍼 크기 이상을 발행하면
     * 발행 스레드가 시작될 때까지 대기합니다.</p>
     *
     * @param handlers         순서대로 실행할 핸들러 목록 (1개 이상, null 요소 불가)
     * @param bufferMultiplier 링버퍼 배수. 2의 거듭제곱, 1 ~ {@value #MAX_BUFFER_MULTIPLIER}
     * @param waitStrategy     소비 스레드 대기 전략
     * @param autoStart        생성 직후 {@link #start()}를 호출할지 여부
     * @throws IllegalArgumentException 인자가 올바르지 않은 경우
     */
    public Stream(List<Handler<T>> handlers, int bufferMultiplier, WaitStrategyType waitStrategy, boolean autoStart) {
        validateHandlers(handlers);
        if (waitStrategy == null) {
            throw new IllegalArgumentException("waitStrategy must not be null");
        }

        disruptor = new Disruptor<>(
                Event::new,
                bufferSizeOf(bufferMultiplier),
                DaemonThreadFactory.INSTANCE,
                ProducerType.MULTI,
                waitStrategy.create()   // Disruptor마다 새 인스턴스 (BlockingWaitStrategy는 인스턴스별 mutex 사용)
        );

        // 기본 FatalExceptionHandler 대신 "로그 + 카운터 + 계속 진행" 처리기를 쓴다.
        // 핸들러 등록 전에 지정해 이 Disruptor의 모든 처리기(Clearing 포함)에 적용되게 한다.
        disruptor.setDefaultExceptionHandler(exceptionHandler);

        // 순차 체인 구성: h0 → h1 → … → h(n-1) (→ Clearing).
        // after(prev).handleEventsWith(next): next는 prev가 처리를 끝낸 sequence까지만 읽는다.
        if (handlers.size() > 1) {
            disruptor.handleEventsWith(handlers.get(0));
            for (int i = 1; i < handlers.size(); i++) {
            	if (i != handlers.size() - 1) {
            		disruptor.after(handlers.get(i - 1)).handleEventsWith(handlers.get(i));
            	} else {
            		// 마지막 핸들러 뒤에 Clearing을 붙여, 처리가 끝난 이벤트의 데이터 참조를 해제한다 (GC 보존 기간 단축).
            		disruptor.after(handlers.get(i - 1)).handleEventsWith(handlers.get(i))
            			.then(new ClearingEventHandler<T>());
            	}
            }
        } else {
            // 핸들러가 1개이면 Clearing을 붙이지 않는다 (1.0.x 동작 유지. 데이터 참조는 슬롯이 재사용될 때까지 남음).
            disruptor.handleEventsWith(handlers.get(0));
        }

        ringBuffer = disruptor.getRingBuffer();

        if (autoStart) {
            start();
        }
    }

    /**
     * 처리 스레드를 시작합니다. 이미 시작한 상태에서 다시 호출하면 아무것도 하지 않습니다.
     *
     * @throws IllegalStateException 이미 정지한 Stream인 경우 (Disruptor는 재시작을 지원하지 않음)
     */
    public synchronized void start() {
        if (stopped) {
            throw new IllegalStateException("Stream cannot be restarted after stop()");
        }
        if (!started) {
            disruptor.start();
            started = true;
        }
    }

    /**
     * 링버퍼에 {@code requiredCapacity}개 이상의 빈 슬롯이 있는지 확인합니다.
     *
     * <p>확인 시점과 실제 발행 시점 사이에 다른 생산자가 슬롯을 가져갈 수 있으므로 참고용으로만 사용합니다.</p>
     *
     * @param requiredCapacity 필요한 슬롯 수
     * @return 빈 슬롯이 충분하면 {@code true}
     */
    public boolean hasAvailableCapacity(int requiredCapacity) {
        return ringBuffer.hasAvailableCapacity(requiredCapacity);
    }

    /**
     * 데이터를 링버퍼에 발행합니다.
     *
     * <p>링버퍼가 가득 차 있으면 빈 슬롯이 생길 때까지 대기합니다 (Disruptor {@code next()}).
     * Windows에서는 이 대기가 약 15.6ms 단위로 이루어지므로, 버퍼가 차지 않도록 크기를 잡아야 합니다.</p>
     *
     * @param initialData 발행할 데이터. 발행 후 처리가 끝날 때까지 변경하면 안 됩니다.
     * @throws IllegalStateException Stream이 정지 중이거나 정지한 경우
     */
    public void publishInitialEvent(T initialData) {
        // 정지 이후 발행은 거부한다. 소비 스레드가 없는 상태에서 버퍼가 차면 생산자가 영구 대기하기 때문이다.
        if (!accepting) {
            throw new IllegalStateException("Stream is stopping or stopped; publish rejected");
        }
        long sequence = ringBuffer.next();
        try {
            Event<T> event = ringBuffer.get(sequence);
            event.setData(initialData);
        } finally {
            // 예외가 나더라도 claim한 sequence는 반드시 publish해야 한다. 그러지 않으면 이후 sequence가 모두 막힌다.
            ringBuffer.publish(sequence);
        }
    }

    /**
     * 기본 대기 시간({@value #DEFAULT_SHUTDOWN_TIMEOUT_MS}ms)으로 {@link #stop(long, TimeUnit)}을 호출합니다.
     *
     * <p>1.0.x에서는 남은 이벤트가 모두 처리될 때까지 무기한 대기했습니다. 1.1.0부터는 대기 시간이 제한됩니다.</p>
     *
     * @throws Exception 기존 시그니처 호환용. 현재 구현은 checked 예외를 던지지 않습니다.
     */
    public void stop() throws Exception {
        stop(DEFAULT_SHUTDOWN_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    /**
     * 새 발행을 거부하고, 남은 이벤트를 최대 {@code timeout}까지 처리한 뒤 처리 스레드를 정지합니다.
     *
     * <p>순서: ① 발행 거부 → ② 체인 마지막 처리기가 cursor에 도달할 때까지 대기(최대 {@code timeout})
     * → ③ 처리 스레드 정지({@code Disruptor.halt()}) → ④ 처리되지 않은 이벤트 수 계산·로그.</p>
     *
     * <p>②를 {@code Disruptor.shutdown(timeout)} 대신 직접 구현한 이유: Disruptor는 아직 RUNNING 상태가 아닌 처리기
     * (스레드가 막 시작되어 {@code run()}에 진입하기 전)를 backlog 계산에서 제외합니다. 그래서 {@code start()} 직후에
     * {@code shutdown()}을 호출하면 이벤트를 하나도 처리하지 않고 반환한 뒤 정지할 수 있습니다 (1.1.0 검증 중 재현).
     * 처리기 상태와 무관한 gating sequence로 판단하면 이 경쟁 상태가 없습니다.</p>
     *
     * <p>시간이 초과되면 {@code halt()}로 정지를 요청하지만, 처리 스레드는 <b>진행 중이던 배치를 끝까지 처리</b>한 뒤 끝납니다.
     * 배치는 최대 링버퍼 크기까지 커질 수 있으므로, 이 메서드가 반환한 뒤(컨텍스트 종료 후)에도 핸들러가 한동안 호출될 수 있습니다.
     * 또 처리기는 배치가 끝날 때 진행 위치를 기록하므로, 반환값은 "처리 완료가 확인되지 않은 건수"의 <b>상한값</b>입니다.
     * 배치 크기 상한(maxBatchSize)은 보고서의 P2 이후 항목입니다.</p>
     *
     * <p>이미 정지한 Stream에 다시 호출하면 정지 동작 없이 현재 값만 반환합니다.</p>
     *
     * @param timeout 최대 대기 시간 (0 이상. 0이면 기다리지 않고 바로 정지)
     * @param unit    {@code timeout}의 단위
     * @return 처리 완료가 확인되지 않은 이벤트 수 (0이면 모두 처리됨. 시간 초과 시에는 상한값)
     * @throws IllegalArgumentException {@code timeout}이 음수이거나 {@code unit}이 null인 경우
     */
    public synchronized long stop(long timeout, TimeUnit unit) {
        if (timeout < 0 || unit == null) {
            throw new IllegalArgumentException("timeout must be >= 0 with a non-null unit, but was " + timeout + " " + unit);
        }
        rejectPublishing();
        if (stopped) {
            return backlog();
        }
        stopped = true;

        if (!started) {
            // 한 번도 시작하지 않았으면 처리 스레드가 없다. 버퍼에 쌓인 이벤트는 처리되지 않은 채 남는다.
            long remaining = backlog();
            if (remaining > 0) {
                log.warn("Stream stopped before start(); " + remaining + " published events were never processed");
            }
            return remaining;
        }

        boolean drained = awaitDrained(unit.toNanos(timeout));
        // 남은 이벤트가 없으면 처리 스레드는 대기 중이므로 바로 끝난다.
        // 시간이 초과됐으면 진행 중인 배치를 끝까지 처리한 뒤 끝난다 (스레드 종료 자체는 기다리지 않음).
        disruptor.halt();

        long remaining = backlog();
        if (remaining > 0) {
            log.warn("Stream halted with " + remaining + " events not confirmed as processed"
                    + (drained ? "" : " (shutdown timeout " + unit.toMillis(timeout) + "ms exceeded;"
                    + " the batch in progress may still complete after halt)"));
        }
        return remaining;
    }

    /**
     * 체인 마지막 처리기가 cursor까지 처리할 때까지 최대 {@code timeoutNanos} 동안 기다립니다.
     *
     * <p>종료 경로에서만 쓰이므로 busy-spin 대신 1ms sleep으로 확인합니다 (Windows에서는 실제 간격이 최대 약 15.6ms).
     * 대기 중 인터럽트되면 더 기다리지 않고 인터럽트 상태를 복원한 뒤 {@code false}를 반환합니다.</p>
     *
     * @param timeoutNanos 최대 대기 시간(ns)
     * @return 남은 이벤트를 모두 처리했으면 {@code true}, 시간 초과·인터럽트면 {@code false}
     */
    private boolean awaitDrained(long timeoutNanos) {
        // 매우 큰 timeout(예: Long.MAX_VALUE ms)으로 마감 시각 계산이 overflow되지 않도록 상한을 둔다.
        long deadline = System.nanoTime() + Math.min(timeoutNanos, Long.MAX_VALUE / 4);
        while (backlog() > 0) {
            if (System.nanoTime() - deadline >= 0) {
                return false;
            }
            try {
                Thread.sleep(1);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return true;
    }

    /**
     * 이후의 {@link #publishInitialEvent(Object)} 호출을 거부하게 합니다. 이미 링버퍼에 있는 이벤트는 그대로 처리됩니다.
     *
     * <p>{@link StreamManager}가 여러 Stream을 정지할 때, drain을 시작하기 전에 모든 Stream의 발행을 먼저 막기 위해 사용합니다.</p>
     */
    void rejectPublishing() {
        accepting = false;
    }

    /**
     * 핸들러에서 발생한 예외의 누적 건수를 반환합니다. 운영 중 오류 감시용입니다.
     *
     * @return 누적 예외 건수
     */
    public long getExceptionCount() {
        return exceptionHandler.getExceptionCount();
    }

    /**
     * 발행(claim)은 되었지만 체인 끝까지 처리되지 않은 이벤트 수를 계산합니다.
     *
     * <p>cursor는 마지막으로 claim된 sequence이고, 최소 gating sequence는 체인 마지막 처리기의 진행 위치입니다.
     * claim 후 아직 publish하지 않은 슬롯도 포함되므로 근사값입니다.</p>
     *
     * @return 미처리 이벤트 수 (0 이상)
     */
    private long backlog() {
        return Math.max(0L, ringBuffer.getCursor() - ringBuffer.getMinimumGatingSequence());
    }

    /**
     * {@code bufferMultiplier}를 검증하고 링버퍼 크기를 계산합니다.
     *
     * @param bufferMultiplier 링버퍼 배수
     * @return 링버퍼 크기 ({@value #BASE_BUFFER_SIZE} × {@code bufferMultiplier})
     * @throws IllegalArgumentException 2의 거듭제곱이 아니거나 1 ~ {@value #MAX_BUFFER_MULTIPLIER} 범위를 벗어난 경우.
     *                                  메시지에 설정 키를 포함합니다.
     */
    static int bufferSizeOf(int bufferMultiplier) {
        // Disruptor는 링버퍼 크기가 2의 거듭제곱이어야 한다. 1024가 2의 거듭제곱이므로 배수도 2의 거듭제곱이어야 한다.
        if (bufferMultiplier < 1 || bufferMultiplier > MAX_BUFFER_MULTIPLIER || Integer.bitCount(bufferMultiplier) != 1) {
            throw new IllegalArgumentException(StreamAutoConfiguration.BUFFER_MULTIPLIER_KEY + " must be a power of 2 in [1, "
                    + MAX_BUFFER_MULTIPLIER + "], but was " + bufferMultiplier);
        }
        return BASE_BUFFER_SIZE * bufferMultiplier;
    }

    /**
     * 핸들러 목록이 비어 있지 않고 null 요소가 없는지 확인합니다.
     *
     * @param handlers 핸들러 목록
     * @throws IllegalArgumentException 목록이 null·비어 있거나 null 요소가 있는 경우
     */
    private static void validateHandlers(List<?> handlers) {
        if (handlers == null || handlers.isEmpty()) {
            throw new IllegalArgumentException("handlers must contain at least one Handler");
        }
        for (Object handler : handlers) {
            if (handler == null) {
                throw new IllegalArgumentException("handlers must not contain null");
            }
        }
    }
}
