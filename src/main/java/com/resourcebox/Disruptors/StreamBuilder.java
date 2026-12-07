package com.resourcebox.Disruptors;

import java.util.List;

/**
 * 같은 핸들러 목록과 설정으로 {@link Stream}을 반복 생성하는 빌더입니다.
 *
 * <p>{@link #build()}가 반환하는 Stream은 <b>시작하지 않은 상태</b>입니다 (1.1.0 동작 변경).
 * 시작과 정지는 {@link StreamManager}의 Spring 수명주기가 담당합니다.
 * Spring 밖에서 직접 쓸 때는 {@link Stream#start()} 또는 {@link StreamManager#start()}를 호출해야 합니다.</p>
 *
 * <p>주의: 생성되는 모든 Stream이 <b>같은 Handler 인스턴스</b>를 공유합니다.
 * Stream이 2개 이상이면 핸들러는 상태가 없거나 thread-safe해야 합니다.</p>
 *
 * @param <T> 이벤트 데이터 타입
 */
public class StreamBuilder<T> {

    private final List<Handler<T>> handlers;
    private final int bufferMultiplier;
    private final WaitStrategyType waitStrategy;

    /**
     * 기존 생성자입니다. 대기 전략 {@link WaitStrategyType#SLEEPING}으로 빌더를 만듭니다.
     *
     * @param handlers         순서대로 실행할 핸들러 목록
     * @param bufferMultiplier 링버퍼 배수 (2의 거듭제곱)
     * @throws IllegalArgumentException 배수가 올바르지 않은 경우
     */
    public StreamBuilder(List<Handler<T>> handlers, int bufferMultiplier) {
        this(handlers, bufferMultiplier, WaitStrategyType.SLEEPING);
    }

    /**
     * 빌더를 만듭니다. 링버퍼 배수는 여기서 바로 검증해서, 잘못된 설정이 bean 생성 시점에 드러나도록 합니다.
     *
     * @param handlers         순서대로 실행할 핸들러 목록
     * @param bufferMultiplier 링버퍼 배수 (2의 거듭제곱, 1 ~ {@value Stream#MAX_BUFFER_MULTIPLIER})
     * @param waitStrategy     소비 스레드 대기 전략
     * @throws IllegalArgumentException 배수가 올바르지 않거나 대기 전략이 null인 경우
     */
    public StreamBuilder(List<Handler<T>> handlers, int bufferMultiplier, WaitStrategyType waitStrategy) {
        Stream.bufferSizeOf(bufferMultiplier);   // 검증만 수행 (실패 시 설정 키가 포함된 예외)
        if (waitStrategy == null) {
            throw new IllegalArgumentException("waitStrategy must not be null");
        }
        this.handlers = handlers;
        this.bufferMultiplier = bufferMultiplier;
        this.waitStrategy = waitStrategy;
    }

    /**
     * 시작하지 않은 새 Stream을 만듭니다.
     *
     * @return 새 Stream (처리 스레드 미시작)
     * @throws IllegalArgumentException 핸들러 목록이 비어 있는 경우
     */
    public Stream<T> build() {
        return new Stream<T>(handlers, bufferMultiplier, waitStrategy, false);
    }

}
