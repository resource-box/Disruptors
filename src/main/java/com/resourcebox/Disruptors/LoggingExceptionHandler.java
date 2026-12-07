package com.resourcebox.Disruptors;

import com.lmax.disruptor.ExceptionHandler;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 핸들러에서 발생한 예외를 로그와 카운터로만 기록하고, 처리를 계속 진행시키는 Disruptor 예외 처리기입니다.
 *
 * <p>Disruptor 기본 처리기({@code FatalExceptionHandler})는 예외를 다시 던집니다. 그러면 처리 스레드가 종료되고,
 * 링버퍼가 가득 차는 순간 생산자가 영구 대기하게 됩니다 (Agent_Generated/ANALYSIS_REPORT.md U1).
 * 이 처리기는 예외를 다시 던지지 않습니다. 그래서 {@code BatchEventProcessor}가 해당 sequence를 처리 완료로 표시하고
 * 다음 이벤트로 넘어갑니다.</p>
 *
 * <p>동작 규칙:</p>
 * <ul>
 *   <li>예외가 난 이벤트는 <b>그 핸들러에서만 건너뜁니다.</b> 체인의 다음 단계 핸들러에는 그대로 전달됩니다.</li>
 *   <li>로그 폭주를 막기 위해 첫 예외는 즉시, 이후에는 {@value #LOG_INTERVAL_SECONDS}초에 1회만 스택 트레이스와 함께
 *       ERROR로 남깁니다. 그 사이에 생략한 건수를 메시지에 포함합니다.</li>
 *   <li>이벤트 내용(payload)은 로그에 남기지 않습니다 (원본 데이터·민감 정보 노출 방지).</li>
 * </ul>
 *
 * <p>스레드 안전성: Stream 하나에 인스턴스 하나를 등록하며, 그 Stream의 모든 처리 스레드(핸들러 H개 + Clearing)가
 * 동시에 호출할 수 있습니다. 따라서 모든 상태를 {@link AtomicLong}으로 관리합니다.</p>
 *
 * @param <T> 이벤트 데이터 타입
 */
final class LoggingExceptionHandler<T> implements ExceptionHandler<Event<T>> {

    private static final Log log = LogFactory.getLog(LoggingExceptionHandler.class);

    /** 반복 예외 로그 간격(초) */
    static final long LOG_INTERVAL_SECONDS = 10;

    private static final long LOG_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(LOG_INTERVAL_SECONDS);

    /** 누적 이벤트 처리 예외 건수 */
    private final AtomicLong exceptionCount = new AtomicLong();

    /**
     * 마지막으로 로그를 남긴 시각 ({@link System#nanoTime()}).
     * 첫 예외를 바로 기록하도록 한 간격 전 시각으로 초기화합니다.
     */
    private final AtomicLong lastLogNanos = new AtomicLong(System.nanoTime() - LOG_INTERVAL_NANOS);

    /** 마지막 로그 시점의 누적 건수. 생략 건수 계산에 사용합니다. */
    private final AtomicLong countAtLastLog = new AtomicLong();

    /**
     * 이벤트 처리 중 발생한 예외를 기록합니다. 예외를 다시 던지지 않으므로 처리 스레드는 계속 동작합니다.
     *
     * @param ex       핸들러가 던진 예외
     * @param sequence 예외가 발생한 이벤트의 sequence
     * @param event    예외가 발생한 이벤트 (로그에 남기지 않음)
     */
    @Override
    public void handleEventException(Throwable ex, long sequence, Event<T> event) {
        long total = exceptionCount.incrementAndGet();
        long now = System.nanoTime();
        long last = lastLogNanos.get();

        // 간격이 지났고 CAS에 성공한 스레드 하나만 로그를 남긴다 (동시에 여러 처리 스레드가 실패해도 1건).
        // nanoTime은 overflow될 수 있으므로 반드시 차이(now - last)로 비교한다.
        if (now - last >= LOG_INTERVAL_NANOS && lastLogNanos.compareAndSet(last, now)) {
            long previous = countAtLastLog.getAndSet(total);
            long suppressed = Math.max(0, total - previous - 1);
            log.error("Event handler failed at sequence " + sequence
                    + " (total failures=" + total + ", suppressed since last log=" + suppressed
                    + "); the event is skipped for this handler and processing continues", ex);
        }
    }

    /**
     * 핸들러의 {@code onStart()}에서 발생한 예외를 기록합니다. 드물게 발생하므로 매번 남깁니다.
     *
     * @param ex 발생한 예외
     */
    @Override
    public void handleOnStartException(Throwable ex) {
        log.error("Event handler failed in onStart()", ex);
    }

    /**
     * 핸들러의 {@code onShutdown()}에서 발생한 예외를 기록합니다. 드물게 발생하므로 매번 남깁니다.
     *
     * @param ex 발생한 예외
     */
    @Override
    public void handleOnShutdownException(Throwable ex) {
        log.error("Event handler failed in onShutdown()", ex);
    }

    /**
     * 지금까지 기록한 이벤트 처리 예외의 누적 건수를 반환합니다.
     *
     * @return 누적 예외 건수
     */
    long getExceptionCount() {
        return exceptionCount.get();
    }
}
