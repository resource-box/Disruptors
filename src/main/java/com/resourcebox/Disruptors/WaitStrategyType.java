package com.resourcebox.Disruptors;

import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.LiteBlockingWaitStrategy;
import com.lmax.disruptor.SleepingWaitStrategy;
import com.lmax.disruptor.WaitStrategy;
import com.lmax.disruptor.YieldingWaitStrategy;

import java.util.Arrays;
import java.util.Locale;
import java.util.function.Supplier;

/**
 * 소비 스레드가 새 이벤트를 기다리는 방식(Disruptor {@link WaitStrategy})을 고르는 설정값입니다.
 *
 * <p>설정 키 {@value StreamAutoConfiguration#WAIT_STRATEGY_KEY}의 문자열을 {@link #from(String)}으로 변환해 사용합니다.
 * 기본값은 기존 동작과 같은 {@link #SLEEPING}입니다.</p>
 *
 * <p>선택 기준 (Windows 11 측정 결과, Agent_Generated/ANALYSIS_REPORT.md §4.6·§4.8):</p>
 * <ul>
 *   <li>Windows에서는 {@code LockSupport.parkNanos()}가 요청 값과 관계없이 약 15.6ms 단위로 잠들기 때문에,
 *       {@link #SLEEPING}은 유휴 후 첫 이벤트 지연이 길고 핸들러 체인(H&gt;1)의 처리량이 크게 떨어집니다.
 *       Windows 배포 서비스는 {@link #BLOCKING}을 권장합니다.</li>
 *   <li>{@link #YIELDING}은 유휴 상태에서도 스레드당 CPU 코어 1개를 사용합니다.
 *       전체 소비 스레드 수(Stream 수 × 핸들러 수)만큼 코어를 전용으로 쓸 수 있을 때만 사용합니다.</li>
 * </ul>
 */
public enum WaitStrategyType {

    /** spin → yield → {@code parkNanos(100)} 순으로 대기합니다. 생산자 쪽 signal 비용이 없습니다. (기존 기본값) */
    SLEEPING("sleeping", SleepingWaitStrategy::new),

    /** lock + condition으로 대기합니다. 유휴 CPU가 거의 없고, 생산자가 발행할 때 소비자를 깨웁니다. */
    BLOCKING("blocking", BlockingWaitStrategy::new),

    /**
     * {@link #BLOCKING}에서 경합이 없을 때의 깨우기를 생략하는 변형입니다.
     * Disruptor 문서상 <b>experimental</b>(lock elision 정확성 미증명)이므로 검증 후 사용합니다.
     */
    LITE_BLOCKING("lite-blocking", LiteBlockingWaitStrategy::new),

    /** spin 후 {@code Thread.yield()}를 반복합니다. 지연은 가장 짧지만 유휴 시에도 코어를 점유합니다. */
    YIELDING("yielding", YieldingWaitStrategy::new);

    /** 설정 파일에 쓰는 문자열 (소문자, 단어 구분은 '-') */
    private final String value;

    /** 대기 전략 인스턴스 생성 함수 */
    private final Supplier<WaitStrategy> factory;

    /**
     * 설정 문자열과 생성 함수를 묶어 enum 상수를 만듭니다.
     *
     * @param value   설정 파일에 쓰는 문자열
     * @param factory 대기 전략 인스턴스 생성 함수
     */
    WaitStrategyType(String value, Supplier<WaitStrategy> factory) {
        this.value = value;
        this.factory = factory;
    }

    /**
     * 설정 파일에 쓰는 문자열을 반환합니다.
     *
     * @return 설정 문자열 (예: {@code "lite-blocking"})
     */
    public String value() {
        return value;
    }

    /**
     * 새 {@link WaitStrategy} 인스턴스를 만듭니다.
     *
     * <p>호출할 때마다 새 인스턴스를 반환합니다. {@link BlockingWaitStrategy}처럼 인스턴스마다 mutex를 가지는
     * 전략이 있으므로, Disruptor(Stream)끼리 하나의 인스턴스를 공유하면 안 됩니다.</p>
     *
     * @return 새 대기 전략 인스턴스
     */
    WaitStrategy create() {
        return factory.get();
    }

    /**
     * 설정 문자열을 {@link WaitStrategyType}으로 변환합니다.
     *
     * <p>앞뒤 공백을 무시하고, 대소문자와 '_'/'-'를 구분하지 않습니다
     * ({@code "Lite_Blocking"}, {@code "LITE-BLOCKING"} 모두 {@link #LITE_BLOCKING}).</p>
     *
     * @param text 설정 값
     * @return 대응하는 대기 전략 종류
     * @throws IllegalArgumentException 값이 비어 있거나 지원하지 않는 값인 경우. 메시지에 설정 키와 허용 값을 포함합니다.
     */
    public static WaitStrategyType from(String text) {
        if (text != null) {
            // 대소문자와 구분자('_' / '-') 차이는 허용한다.
            String normalized = text.trim().toLowerCase(Locale.ROOT).replace('_', '-');
            for (WaitStrategyType type : values()) {
                if (type.value.equals(normalized)) {
                    return type;
                }
            }
        }
        String allowed = Arrays.toString(Arrays.stream(values()).map(WaitStrategyType::value).toArray());
        throw new IllegalArgumentException(StreamAutoConfiguration.WAIT_STRATEGY_KEY + " must be one of " + allowed
                + ", but was '" + text + "'");
    }
}
