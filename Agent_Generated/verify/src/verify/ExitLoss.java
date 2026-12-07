package verify;

import com.resourcebox.Disruptors.StreamManager;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.util.List;
import java.util.Map;

/**
 * JVM 종료 시 링버퍼에 남은 이벤트가 어떻게 되는지 확인 (Spring Boot처럼 registerShutdownHook 사용).
 * main 종료 -> 비데몬 스레드 없음 -> JVM 종료 시작 -> Disruptor 데몬 스레드는 drain 없이 중단.
 */
public class ExitLoss {
    public static void main(String[] args) {
        Verify.SlowHandler h = new Verify.SlowHandler();
        Verify.HANDLERS = List.of(h);
        AnnotationConfigApplicationContext c = Verify.ctx(Map.of("LMAX.list.size", "1", "LMAX.buffer.multiplier", "1"), Verify.ListConfig.class);
        c.registerShutdownHook();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try { Thread.sleep(300); } catch (InterruptedException ignored) { }
            System.out.println("[ExitLoss] JVM shutdown: published=1000, processed=" + h.processed.get()
                    + " -> unprocessed (lost) = " + (1000 - h.processed.get()));
        }));
        @SuppressWarnings("unchecked") StreamManager<Object> mgr = c.getBean(StreamManager.class);
        for (int i = 0; i < 1000; i++) mgr.getNextStream().publishInitialEvent(i);
        System.out.println("[ExitLoss] main returns right after publishing 1000 events (handler ~1ms/event)");
    }
}
