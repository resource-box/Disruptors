package com.resourcebox.Disruptors;

import java.util.List;
import java.lang.reflect.Array;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * LMAX Disruptor 처리 파이프라인을 Spring bean으로 등록하는 설정 클래스입니다.
 *
 * <p>등록 방법: 소비 애플리케이션의 설정 클래스에서 {@code @Import(StreamAutoConfiguration.class)}로 가져옵니다.
 * Spring Boot 자동 구성 파일({@code AutoConfiguration.imports})은 제공하지 않으므로, Import하지 않으면
 * 컴포넌트 스캔 범위에 이 패키지가 포함될 때만 등록됩니다.</p>
 *
 * <p>등록 bean:</p>
 * <ul>
 *   <li>{@link StreamBuilder} — 핸들러 목록, 링버퍼 배수, 대기 전략으로 Stream을 만듭니다.</li>
 *   <li>{@code Stream<T>[]} — {@value #LIST_SIZE_KEY}개의 Stream (시작하지 않은 상태)</li>
 *   <li>{@link StreamManager} — Stream 선택과 수명주기(시작·정지) 담당</li>
 * </ul>
 *
 * <p>설정 키:</p>
 * <table>
 *   <caption>LMAX 설정</caption>
 *   <tr><th>키</th><th>필수</th><th>기본값</th><th>검증</th></tr>
 *   <tr><td>{@value #LIST_SIZE_KEY}</td><td>O</td><td>-</td><td>1 이상</td></tr>
 *   <tr><td>{@value #BUFFER_MULTIPLIER_KEY}</td><td>O</td><td>-</td><td>2의 거듭제곱, 1 ~ 1048576</td></tr>
 *   <tr><td>{@value #WAIT_STRATEGY_KEY}</td><td></td><td>sleeping</td><td>sleeping | blocking | lite-blocking | yielding</td></tr>
 *   <tr><td>{@value #SHUTDOWN_TIMEOUT_KEY}</td><td></td><td>10000</td><td>0 이상</td></tr>
 * </table>
 *
 * <p>제약: 클래스의 타입 인자 {@code T}는 Spring이 해석하지 못합니다. 그래서 {@code List<Handler<T>>}에는 컨텍스트의
 * <b>모든</b> {@link Handler} bean이 주입되고, 컨텍스트 하나에 파이프라인 하나만 구성할 수 있습니다.
 * 핸들러 실행 순서는 {@code List<Handler<T>>} 타입 bean 하나로 공급하면 리스트 순서를 따르고,
 * 개별 bean으로 공급하면 {@code @Order} 순서를 따릅니다.</p>
 *
 * @param <T> 이벤트 데이터 타입
 */
@Configuration
public class StreamAutoConfiguration<T> {

    /** Stream(독립 Disruptor) 개수 설정 키 */
    public static final String LIST_SIZE_KEY = "LMAX.list.size";

    /** 링버퍼 배수 설정 키. 링버퍼 크기 = 1024 × 배수 */
    public static final String BUFFER_MULTIPLIER_KEY = "LMAX.buffer.multiplier";

    /** 대기 전략 설정 키 ({@link WaitStrategyType}) */
    public static final String WAIT_STRATEGY_KEY = "LMAX.wait.strategy";

    /** 종료 시 남은 이벤트 처리를 기다리는 최대 시간(ms) 설정 키 */
    public static final String SHUTDOWN_TIMEOUT_KEY = "LMAX.shutdown.timeout.ms";

    /**
     * Stream 생성용 빌더를 등록합니다.
     *
     * @param handlers         체인에 연결할 핸들러 목록 (실행 순서대로)
     * @param bufferMultiplier {@value #BUFFER_MULTIPLIER_KEY} 값
     * @param waitStrategy     {@value #WAIT_STRATEGY_KEY} 값 (기본 {@code sleeping})
     * @return Stream 빌더
     * @throws IllegalArgumentException 배수 또는 대기 전략 값이 올바르지 않은 경우 (메시지에 설정 키 포함)
     */
    @Bean
    public StreamBuilder<T> streamBuilder(List<Handler<T>> handlers,
                                          @Value("${" + BUFFER_MULTIPLIER_KEY + "}") int bufferMultiplier,
                                          @Value("${" + WAIT_STRATEGY_KEY + ":sleeping}") String waitStrategy) {
        return new StreamBuilder<>(handlers, bufferMultiplier, WaitStrategyType.from(waitStrategy));
    }

    /**
     * {@value #LIST_SIZE_KEY}개의 Stream을 만들어 배열 bean으로 등록합니다. 각 Stream은 시작하지 않은 상태입니다.
     *
     * @param streamBuilder Stream 빌더
     * @param streamSize    {@value #LIST_SIZE_KEY} 값
     * @return Stream 배열
     * @throws IllegalArgumentException {@code streamSize}가 1 미만인 경우
     */
    @Bean
    public Stream<T>[] streamArray(StreamBuilder<T> streamBuilder, @Value("${" + LIST_SIZE_KEY + "}") int streamSize) {
        if (streamSize < 1) {
            throw new IllegalArgumentException(LIST_SIZE_KEY + " must be >= 1, but was " + streamSize);
        }
        // 제네릭 배열은 직접 생성할 수 없으므로 리플렉션으로 만든다.
        @SuppressWarnings("unchecked")
        Stream<T>[] streamArray = (Stream<T>[]) Array.newInstance(Stream.class, streamSize);
        for (int i = 0; i < streamSize; i++) {
            streamArray[i] = streamBuilder.build();
        }
        return streamArray;
    }

    /**
     * Stream 선택과 수명주기를 담당하는 {@link StreamManager}를 등록합니다.
     *
     * <p>{@link StreamManager}는 {@code SmartLifecycle}이므로, 컨텍스트 refresh가 끝날 때 모든 Stream이 시작되고
     * 컨텍스트가 닫힐 때 남은 이벤트를 처리한 뒤 정지합니다.</p>
     *
     * @param streamArray       Stream 배열
     * @param shutdownTimeoutMs {@value #SHUTDOWN_TIMEOUT_KEY} 값 (기본 {@value Stream#DEFAULT_SHUTDOWN_TIMEOUT_MS})
     * @return StreamManager
     * @throws IllegalArgumentException {@code shutdownTimeoutMs}가 음수인 경우
     */
    @Bean
    public StreamManager<T> streamManager(Stream<T>[] streamArray,
                                          @Value("${" + SHUTDOWN_TIMEOUT_KEY + ":" + Stream.DEFAULT_SHUTDOWN_TIMEOUT_MS + "}") long shutdownTimeoutMs) {
        return new StreamManager<>(streamArray, shutdownTimeoutMs);
    }

}
