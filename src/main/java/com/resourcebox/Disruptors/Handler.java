package com.resourcebox.Disruptors;

import com.lmax.disruptor.EventHandler;
import lombok.Getter;

/**
 * 파이프라인 핸들러의 기본 클래스입니다. 하위 클래스에서 {@link #process(Event)}를 재정의해 비즈니스 로직을 구현합니다.
 *
 * <p>스레드 모델: 핸들러는 Stream마다 전용 처리 스레드 하나에서 호출됩니다. 하지만 {@link StreamBuilder}로 만든
 * 여러 Stream은 <b>같은 핸들러 인스턴스를 공유</b>하므로, Stream이 2개 이상이면 이 인스턴스가 여러 스레드에서
 * 동시에 호출됩니다. 상태(카운터, 버퍼, 직렬화기 등)를 가진다면 thread-safe하게 구현해야 합니다.</p>
 *
 * <p>예외: {@link #process(Event)}에서 던진 예외는 {@link LoggingExceptionHandler}가 기록하고, 해당 이벤트는 이 핸들러에서만
 * 건너뛴 채 처리를 계속합니다 (체인의 다음 핸들러에는 그대로 전달됨).</p>
 *
 * <p>배치 단위 처리(예: {@code endOfBatch}에서 일괄 flush)가 필요하면 {@link #onEvent(Event, long, boolean)}을
 * 직접 재정의할 수 있습니다.</p>
 *
 * @param <T> 이벤트 데이터 타입
 */
@Getter
public class Handler<T> implements EventHandler<Event<T>> {

    /**
     * Disruptor가 이벤트마다 호출하는 진입점입니다. 기본 구현은 {@link #process(Event)}에 위임합니다.
     *
     * @param event      처리할 이벤트
     * @param sequence   이벤트의 링버퍼 sequence
     * @param endOfBatch 이번 배치의 마지막 이벤트이면 {@code true}
     */
    @Override
    public void onEvent(Event<T> event, long sequence, boolean endOfBatch) {
        process(event);
    }

    /**
     * 이벤트 하나를 처리합니다. 하위 클래스에서 재정의합니다. 기본 구현은 아무것도 하지 않습니다.
     *
     * @param event 처리할 이벤트 ({@code event.getData()}로 데이터 조회. getter는 Lombok이 생성)
     */
    protected void process(Event<T> event) { }

}
