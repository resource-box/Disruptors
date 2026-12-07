package com.resourcebox.Disruptors;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.context.SmartLifecycle;

import java.util.concurrent.TimeUnit;

/**
 * 여러 {@link Stream}(샤드) 중 발행할 Stream을 골라 주고, 모든 Stream의 시작과 정지를 Spring 수명주기에 맞춰 관리합니다.
 *
 * <p><b>Stream 선택:</b> 생산자 스레드마다 다음에 쓸 인덱스를 {@link ThreadLocal}로 기억해 round-robin으로 고르며,
 * 빈 슬롯이 있는 Stream을 우선합니다. 모든 Stream이 가득 차 있으면 시작 인덱스의 Stream을 반환하고,
 * 이때 발행은 빈 슬롯이 생길 때까지 대기합니다. 한 생산자의 이벤트가 여러 Stream으로 흩어지므로
 * <b>발행 순서는 보장되지 않습니다.</b></p>
 *
 * <p><b>수명주기({@link SmartLifecycle}):</b></p>
 * <ul>
 *   <li>{@link #start()}: 컨텍스트 refresh가 끝나는 시점에 모든 Stream의 처리 스레드를 시작합니다.
 *       기동 도중 다른 bean 생성이 실패해도 스레드가 남지 않습니다.</li>
 *   <li>{@link #stop()}: 컨텍스트 종료 시 모든 Stream의 발행을 먼저 막고, 공유 마감 시각까지 남은 이벤트를 처리한 뒤 정지합니다.
 *       JVM 종료(Spring shutdown hook) 시 링버퍼에 남은 이벤트가 유실되는 것을 막습니다.</li>
 *   <li>phase는 {@link #PHASE}입니다. 웹 서버·메시지 리스너 같은 생산자보다 먼저 시작하고 나중에 정지합니다.</li>
 *   <li>Disruptor가 재시작을 지원하지 않으므로, 정지한 뒤 다시 시작할 수 없습니다.</li>
 * </ul>
 *
 * @param <T> 이벤트 데이터 타입
 */
public class StreamManager<T> implements SmartLifecycle {

    private static final Log log = LogFactory.getLog(StreamManager.class);

    /**
     * 수명주기 phase. {@link SmartLifecycle#DEFAULT_PHASE}보다 4096 작습니다.
     *
     * <p>Spring은 phase가 작은 bean부터 시작하고 큰 bean부터 정지합니다. Spring Boot 웹 서버(DEFAULT_PHASE - 2048),
     * graceful shutdown(DEFAULT_PHASE - 1024), 기본 phase를 쓰는 리스너 컨테이너보다 작게 두어,
     * <b>생산자가 먼저 멈춘 뒤</b> 링버퍼를 비우도록 합니다.</p>
     */
    public static final int PHASE = SmartLifecycle.DEFAULT_PHASE - 4096;

    private final Stream<T>[] streamList;
    private final boolean isSingleStream;

    /** 생산자 스레드별 다음 Stream 인덱스. Stream이 1개이면 사용하지 않습니다. */
    private final ThreadLocal<Integer> threadLocalIndex;

    /** 정지 시 남은 이벤트 처리를 기다리는 최대 시간(ms). 모든 Stream이 공유하는 마감 시간입니다. */
    private final long shutdownTimeoutMs;

    /** {@link #start()} 이후 {@link #stop()} 전까지 {@code true} */
    private volatile boolean running;

    /**
     * 기존 생성자입니다. 종료 대기 시간 {@value Stream#DEFAULT_SHUTDOWN_TIMEOUT_MS}ms로 만듭니다.
     *
     * @param streamList 관리할 Stream 배열 (1개 이상)
     * @throws IllegalArgumentException 배열이 null·비어 있거나 null 요소가 있는 경우
     */
    public StreamManager(Stream<T>[] streamList) {
        this(streamList, Stream.DEFAULT_SHUTDOWN_TIMEOUT_MS);
    }

    /**
     * StreamManager를 만듭니다. 이 생성자는 Stream을 시작하지 않습니다 ({@link #start()} 또는 Spring 수명주기가 담당).
     *
     * @param streamList        관리할 Stream 배열 (1개 이상, null 요소 불가)
     * @param shutdownTimeoutMs 정지 시 남은 이벤트 처리를 기다리는 최대 시간(ms, 0 이상)
     * @throws IllegalArgumentException 인자가 올바르지 않은 경우
     */
    public StreamManager(Stream<T>[] streamList, long shutdownTimeoutMs) {
        if (streamList == null || streamList.length == 0) {
            throw new IllegalArgumentException("streamList must contain at least one Stream (check "
                    + StreamAutoConfiguration.LIST_SIZE_KEY + ")");
        }
        for (Stream<T> stream : streamList) {
            if (stream == null) {
                throw new IllegalArgumentException("streamList must not contain null");
            }
        }
        if (shutdownTimeoutMs < 0) {
            throw new IllegalArgumentException(StreamAutoConfiguration.SHUTDOWN_TIMEOUT_KEY + " must be >= 0, but was "
                    + shutdownTimeoutMs);
        }
        this.streamList = streamList;
        this.shutdownTimeoutMs = shutdownTimeoutMs;
        this.isSingleStream = streamList.length == 1;
        this.threadLocalIndex = this.isSingleStream ? null : ThreadLocal.withInitial(() -> 0);
    }

    /**
     * 발행할 Stream을 고릅니다. 1.1.0부터는 {@code null}을 반환하지 않습니다 (빈 배열은 생성자에서 거부).
     *
     * <p>현재 스레드의 시작 인덱스부터 한 바퀴 돌며 빈 슬롯이 있는 첫 Stream을 반환합니다.
     * 모두 가득 차 있으면 시작 인덱스의 Stream을 반환합니다. 이 경우 발행은 빈 슬롯이 생길 때까지 대기합니다.</p>
     *
     * @return 발행할 Stream
     */
    public Stream<T> getNextStream() {
        if (isSingleStream) {
            return streamList[0];
        }

        int startIndex = threadLocalIndex.get();
        int currentIndex = startIndex;

        // 시작 인덱스부터 한 바퀴 돌며 빈 슬롯이 있는 Stream을 찾는다.
        // 확인(hasAvailableCapacity)과 발행 사이에 다른 생산자가 슬롯을 가져갈 수 있으므로 "가능성이 높은 Stream"을 고르는 휴리스틱이다.
        do {
            Stream<T> stream = streamList[currentIndex];
            if (stream.hasAvailableCapacity(1)) {
                threadLocalIndex.set((currentIndex + 1) % streamList.length);
                return stream;
            }
            currentIndex = (currentIndex + 1) % streamList.length;
        } while (currentIndex != startIndex);

        // 모든 Stream이 가득 찼다: 시작 인덱스의 Stream을 반환하고, 다음 호출은 다음 Stream부터 시작한다.
        Stream<T> fallbackStream = streamList[startIndex];
        threadLocalIndex.set((startIndex + 1) % streamList.length);

        return fallbackStream;
    }

    /**
     * 모든 Stream의 처리 스레드를 시작합니다. Spring 컨텍스트에서는 refresh가 끝날 때 자동으로 호출됩니다.
     *
     * <p>이미 시작한 Stream은 건너뜁니다 (예: 기존 생성자 {@code new Stream(handlers, m)}로 만든 Stream).</p>
     *
     * @throws IllegalStateException 이미 정지한 Stream이 있는 경우 (재시작 미지원)
     */
    @Override
    public void start() {
        for (Stream<T> stream : streamList) {
            stream.start();
        }
        running = true;
        log.info("Started " + streamList.length + " LMAX stream(s)");
    }

    /**
     * 모든 Stream을 정지합니다. Spring 컨텍스트에서는 종료 시 자동으로 호출됩니다.
     *
     * <p>순서:</p>
     * <ol>
     *   <li>모든 Stream의 발행을 먼저 막는다. 이후 발행은 {@link IllegalStateException}으로 거부된다.</li>
     *   <li>공유 마감 시각({@code 지금 + shutdownTimeoutMs})까지 Stream별로 남은 이벤트 처리를 기다린다.
     *       각 Stream은 독립된 스레드에서 동시에 처리되므로, 전체 소요 시간은 Stream 수와 관계없이 최대 {@code shutdownTimeoutMs}이다.</li>
     *   <li>마감 시각을 넘긴 Stream은 정지를 요청하고, 처리 완료가 확인되지 않은 이벤트 합계(상한값)를 WARN으로 남긴다.
     *       이때 처리 스레드는 진행 중이던 배치를 끝까지 처리하므로, 핸들러가 이 메서드 반환 후에도 잠시 호출될 수 있다.</li>
     * </ol>
     */
    @Override
    public void stop() {
        for (Stream<T> stream : streamList) {
            stream.rejectPublishing();
        }

        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(shutdownTimeoutMs);
        long unprocessed = 0;
        for (Stream<T> stream : streamList) {
            long remainingNanos = Math.max(0L, deadline - System.nanoTime());
            unprocessed += stream.stop(remainingNanos, TimeUnit.NANOSECONDS);
        }
        running = false;

        if (unprocessed > 0) {
            log.warn("Stopped " + streamList.length + " LMAX stream(s); up to " + unprocessed
                    + " events were not confirmed as processed (shutdown timeout " + shutdownTimeoutMs + "ms)");
        } else {
            log.info("Stopped " + streamList.length + " LMAX stream(s); all published events were processed");
        }
    }

    /**
     * 수명주기 실행 상태를 반환합니다.
     *
     * @return {@link #start()} 이후 {@link #stop()} 전이면 {@code true}
     */
    @Override
    public boolean isRunning() {
        return running;
    }

    /**
     * 수명주기 phase를 반환합니다.
     *
     * @return {@link #PHASE}
     */
    @Override
    public int getPhase() {
        return PHASE;
    }

    /**
     * 정지 시 남은 이벤트 처리를 기다리는 최대 시간을 반환합니다.
     *
     * @return 종료 대기 시간(ms)
     */
    public long getShutdownTimeoutMs() {
        return shutdownTimeoutMs;
    }
}
