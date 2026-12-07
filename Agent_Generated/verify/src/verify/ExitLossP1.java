package verify;

import com.resourcebox.Disruptors.StreamAutoConfiguration;
import com.resourcebox.Disruptors.StreamManager;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

import java.util.List;
import java.util.Map;

/**
 * 1.1.0: JVM 종료(Spring shutdown hook) 시 링버퍼에 남은 이벤트가 처리되는지 확인.
 * 결과는 DisposableBean.destroy()에서 출력한다. Spring은 close() 중 Lifecycle stop을 끝낸 뒤 bean을 destroy하므로,
 * 이 시점의 처리 건수가 "종료 시 최종 처리 건수"다 (shutdown hook 스레드에서 동기 실행 → JVM이 기다림).
 */
public class ExitLossP1 {

    static final Verify.SlowHandler HANDLER = new Verify.SlowHandler();

    @Configuration
    @Import(StreamAutoConfiguration.class)
    public static class Config {
        @Bean public List<com.resourcebox.Disruptors.Handler<Object>> handlers() { return List.of(HANDLER); }
        @Bean public DisposableBean reporter() {
            return () -> System.out.println("[ExitLossP1] after lifecycle stop: published=1000, processed=" + HANDLER.processed.get()
                    + " -> unprocessed (lost) = " + (1000 - HANDLER.processed.get()));
        }
    }

    public static void main(String[] args) {
        AnnotationConfigApplicationContext c = Verify.ctx(Map.of("LMAX.list.size", "1", "LMAX.buffer.multiplier", "1"), Config.class);
        c.registerShutdownHook();
        @SuppressWarnings("unchecked") StreamManager<Object> mgr = c.getBean(StreamManager.class);
        for (int i = 0; i < 1000; i++) mgr.getNextStream().publishInitialEvent(i);
        System.out.println("[ExitLossP1] main returns right after publishing 1000 events (handler ~1-2ms/event)");
    }
}
