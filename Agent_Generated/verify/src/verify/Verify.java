package verify;

import com.resourcebox.Disruptors.Event;
import com.resourcebox.Disruptors.Handler;
import com.resourcebox.Disruptors.Stream;
import com.resourcebox.Disruptors.StreamAutoConfiguration;
import com.resourcebox.Disruptors.StreamManager;
import com.lmax.disruptor.RingBuffer;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.MapPropertySource;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * 기능/구조 검증 시나리오 (A~G). 라이브러리 소스는 수정하지 않고 그대로 컴파일해 사용한다.
 */
public class Verify {

    // ------------------------------------------------------------------ helpers
    static AnnotationConfigApplicationContext ctx(Map<String, Object> props, Class<?>... configs) {
        AnnotationConfigApplicationContext c = new AnnotationConfigApplicationContext();
        c.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", new HashMap<>(props)));
        c.register(configs);
        c.refresh();
        return c;
    }

    @SuppressWarnings("unchecked")
    static Stream<Object>[] streams(AnnotationConfigApplicationContext c) {
        return c.getBean("streamArray", Stream[].class);
    }

    /** 모든 gating sequence(=파이프라인 마지막 소비자)가 cursor에 도달할 때까지 대기. volatile read로 HB 확보. */
    static boolean awaitDrained(Stream<?>[] ss, long timeoutMs) throws InterruptedException {
        long end = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < end) {
            boolean all = true;
            for (Stream<?> s : ss) {
                RingBuffer<?> rb = s.getRingBuffer();
                if (rb.getMinimumGatingSequence() != rb.getCursor()) { all = false; break; }
            }
            if (all) return true;
            Thread.sleep(5);
        }
        return false;
    }

    static int countRetained(Stream<?> s) {
        RingBuffer<? extends Event<?>> rb = s.getRingBuffer();
        int n = 0;
        for (int i = 0; i < rb.getBufferSize(); i++) if (rb.get(i).getData() != null) n++;
        return n;
    }

    static int liveThreadsNamedThreadDash() {
        int n = 0;
        for (Thread t : Thread.getAllStackTraces().keySet()) if (t.getName().startsWith("Thread-") && t.isAlive()) n++;
        return n;
    }

    static void title(String s) { System.out.println(); System.out.println("=== " + s); }

    // ------------------------------------------------------------------ handlers
    /** 일반적인 "상태를 가진" 핸들러 (단일 스레드 호출을 가정하고 plain field 사용) */
    public static class StatefulHandler extends Handler<Object> {
        final String name;
        final Set<String> threads = ConcurrentHashMap.newKeySet();
        long plainCounter;                       // Disruptor 단일 스레드 가정 하의 일반 필드
        final AtomicLong atomicCounter = new AtomicLong();
        StatefulHandler(String name) { this.name = name; }
        @Override protected void process(Event<Object> e) {
            threads.add(Thread.currentThread().getName());
            plainCounter++;
            atomicCounter.incrementAndGet();
        }
    }

    public static class NoopHandler extends Handler<Object> {
        @Override protected void process(Event<Object> e) { }
    }

    public static class ThrowOnceHandler extends Handler<Object> {
        final AtomicLong seen = new AtomicLong();
        volatile Thread worker;
        @Override protected void process(Event<Object> e) {
            worker = Thread.currentThread();
            if (seen.incrementAndGet() == 10) throw new IllegalStateException("simulated failure at 10th event");
        }
    }

    public static class SlowHandler extends Handler<Object> {
        final AtomicLong processed = new AtomicLong();
        @Override protected void process(Event<Object> e) {
            try { Thread.sleep(1); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
            processed.incrementAndGet();
        }
    }

    // ------------------------------------------------------------------ configs (consumer 사용 패턴과 동일: List bean + @Import)
    static List<Handler<Object>> HANDLERS;

    @Configuration
    @Import(StreamAutoConfiguration.class)
    public static class ListConfig {
        @Bean public List<Handler<Object>> handlers() { return HANDLERS; }
    }

    /** 서로 다른 T를 가진 Handler bean 2개를 개별 bean으로 등록 */
    @Configuration
    @Import(StreamAutoConfiguration.class)
    public static class MixedGenericConfig {
        static final AtomicInteger stringCalls = new AtomicInteger();
        static final AtomicInteger intCalls = new AtomicInteger();
        static final AtomicReference<Throwable> intError = new AtomicReference<>();
        @Bean public Handler<String> stringHandler() {
            return new Handler<>() { @Override protected void process(Event<String> e) { stringCalls.incrementAndGet(); } };
        }
        @Bean public Handler<Integer> integerHandler() {
            return new Handler<>() { @Override protected void process(Event<Integer> e) {
                intCalls.incrementAndGet();
                try { Integer v = e.getData(); if (v == null) throw new NullPointerException(); }
                catch (Throwable t) { intError.compareAndSet(null, t); }
            } };
        }
    }

    // ------------------------------------------------------------------ scenarios
    public static void main(String[] args) throws Exception {
        System.out.println("JDK " + Runtime.version() + ", cpus=" + Runtime.getRuntime().availableProcessors());
        scenarioA();
        scenarioB();
        scenarioC();
        scenarioD();
        scenarioE();
        scenarioF();
        scenarioG();
        System.out.println();
        System.out.println("DONE");
        System.exit(0);
    }

    /** A. 핸들러 인스턴스 공유 / 스레드 수 / 클리어 동작 (S=4, H=2) */
    static void scenarioA() throws Exception {
        title("A. shared handler instances across streams (list.size=4, multiplier=1, H=2)");
        StatefulHandler h0 = new StatefulHandler("h0"), h1 = new StatefulHandler("h1");
        HANDLERS = List.of(h0, h1);
        int before = liveThreadsNamedThreadDash();
        AnnotationConfigApplicationContext c = ctx(Map.of("LMAX.list.size", "4", "LMAX.buffer.multiplier", "1"), ListConfig.class);
        int after = liveThreadsNamedThreadDash();
        System.out.println("consumer threads created by context = " + (after - before) + " (expected S*(H+1) = 4*3 = 12)");

        @SuppressWarnings("unchecked") StreamManager<Object> mgr = c.getBean(StreamManager.class);
        int producers = 4, perProducer = 500_000;
        Object payload = new Object();
        ExecutorService ex = Executors.newFixedThreadPool(producers);
        List<Future<?>> fs = new ArrayList<>();
        for (int p = 0; p < producers; p++) fs.add(ex.submit(() -> { for (int i = 0; i < perProducer; i++) mgr.getNextStream().publishInitialEvent(payload); }));
        for (Future<?> f : fs) f.get();
        ex.shutdown();
        boolean drained = awaitDrained(streams(c), 30_000);
        long total = (long) producers * perProducer;
        System.out.println("drained=" + drained + ", published=" + total);
        for (StatefulHandler h : List.of(h0, h1)) {
            System.out.println(h.name + ": distinct calling threads=" + h.threads.size() + " " + new TreeSet<>(h.threads)
                    + ", atomicCounter=" + h.atomicCounter.get() + ", plainCounter=" + h.plainCounter
                    + ", lostUpdates=" + (h.atomicCounter.get() - h.plainCounter));
        }
        int retained = 0;
        for (Stream<Object> s : streams(c)) retained += countRetained(s);
        System.out.println("ring buffer slots still holding data after drain (H=2 -> clearing handler added) = " + retained);
        c.close();
        Thread.sleep(200);
        System.out.println("'Thread-*' consumer threads still alive after context.close() = " + (liveThreadsNamedThreadDash() - before));
    }

    /** B. H=1이면 ClearingEventHandler가 붙지 않음 */
    static void scenarioB() throws Exception {
        title("B. single handler -> no ClearingEventHandler (list.size=1, H=1)");
        HANDLERS = List.of(new NoopHandler());
        int before = liveThreadsNamedThreadDash();
        AnnotationConfigApplicationContext c = ctx(Map.of("LMAX.list.size", "1", "LMAX.buffer.multiplier", "1"), ListConfig.class);
        System.out.println("consumer threads created = " + (liveThreadsNamedThreadDash() - before) + " (H=1 -> 1, no clearing thread)");
        @SuppressWarnings("unchecked") StreamManager<Object> mgr = c.getBean(StreamManager.class);
        for (int i = 0; i < 100; i++) mgr.getNextStream().publishInitialEvent(new byte[64 * 1024]);
        awaitDrained(streams(c), 5_000);
        System.out.println("published 100 x 64KiB payloads; slots still referencing payload after processing = " + countRetained(streams(c)[0])
                + " (~" + (countRetained(streams(c)[0]) * 64) + " KiB retained until slot reuse)");
        c.close();
    }

    /** C. 핸들러 예외 1건 -> 처리 스레드 종료 -> 생산자 영구 대기 -> stop() 영구 spin */
    static void scenarioC() throws Exception {
        title("C. one exception in handler (list.size=1, multiplier=1 -> buffer 1024)");
        ThrowOnceHandler h = new ThrowOnceHandler();
        HANDLERS = List.of(h);
        AnnotationConfigApplicationContext c = ctx(Map.of("LMAX.list.size", "1", "LMAX.buffer.multiplier", "1"), ListConfig.class);
        @SuppressWarnings("unchecked") StreamManager<Object> mgr = c.getBean(StreamManager.class);
        AtomicInteger published = new AtomicInteger();
        Thread producer = new Thread(() -> { for (int i = 0; i < 3000; i++) { mgr.getNextStream().publishInitialEvent(i); published.incrementAndGet(); } }, "producer-C");
        producer.setDaemon(true);
        producer.start();
        Thread.sleep(3000);
        Thread w = h.worker;
        System.out.println("after 3s: published=" + published.get() + "/3000, handler saw=" + h.seen.get()
                + ", handler thread alive=" + (w != null && w.isAlive()));
        StackTraceElement[] st = producer.getStackTrace();
        System.out.println("producer state=" + producer.getState() + ", blocked at " + (st.length > 2 ? st[0] + " <- " + st[1] + " <- " + st[2] : Arrays.toString(st)));
        @SuppressWarnings("unchecked") Stream<Object> s = streams(c)[0];
        Thread stopper = new Thread(() -> { try { s.stop(); } catch (Exception e) { e.printStackTrace(); } }, "stopper-C");
        stopper.setDaemon(true);
        stopper.start();
        stopper.join(3000);
        System.out.println("Stream.stop() returned within 3s = " + !stopper.isAlive() + ", stopper state=" + stopper.getState());
        RingBuffer<Event<Object>> rb = s.getRingBuffer();
        System.out.println("at stop(): cursor=" + rb.getCursor() + ", end-of-chain sequence=" + rb.getMinimumGatingSequence()
                + " -> unprocessed events skipped by shutdown = " + (rb.getCursor() - rb.getMinimumGatingSequence()));
        Thread.sleep(1000);
        System.out.println("1s after stop(): producer state=" + producer.getState() + ", published=" + published.get() + "/3000 (still blocked)");
        // 이 컨텍스트는 의도적으로 close하지 않음 (stop()이 spin 중)
    }

    /** D. context close 시 Disruptor 미종료 */
    static void scenarioD() throws Exception {
        title("D. context.close() does not stop disruptors (list.size=1, H=1, 1ms handler)");
        SlowHandler h = new SlowHandler();
        HANDLERS = List.of(h);
        int before = liveThreadsNamedThreadDash();
        AnnotationConfigApplicationContext c = ctx(Map.of("LMAX.list.size", "1", "LMAX.buffer.multiplier", "1"), ListConfig.class);
        @SuppressWarnings("unchecked") StreamManager<Object> mgr = c.getBean(StreamManager.class);
        for (int i = 0; i < 1000; i++) mgr.getNextStream().publishInitialEvent(i);
        c.close();
        long atClose = h.processed.get();
        Thread.sleep(500);
        System.out.println("published=1000, processed at close=" + atClose + ", processed 500ms after close=" + h.processed.get()
                + ", consumer threads alive after close=" + (liveThreadsNamedThreadDash() - before));
    }

    /** E. 설정값 검증 부재 */
    static void scenarioE() {
        title("E. configuration validation");
        HANDLERS = List.of(new NoopHandler());
        tryCtx("multiplier=3 (1024*3=3072)", Map.of("LMAX.list.size", "1", "LMAX.buffer.multiplier", "3"));
        tryCtx("missing LMAX.list.size", Map.of("LMAX.buffer.multiplier", "1"));
        try {
            AnnotationConfigApplicationContext c = ctx(Map.of("LMAX.list.size", "0", "LMAX.buffer.multiplier", "1"), ListConfig.class);
            @SuppressWarnings("unchecked") StreamManager<Object> mgr = c.getBean(StreamManager.class);
            System.out.println("list.size=0 -> context started OK, getNextStream() = " + mgr.getNextStream());
            c.close();
        } catch (Exception e) {
            System.out.println("list.size=0 -> " + rootMsg(e));
        }
    }

    static void tryCtx(String label, Map<String, Object> props) {
        try {
            ctx(props, ListConfig.class).close();
            System.out.println(label + " -> started OK");
        } catch (Exception e) {
            System.out.println(label + " -> FAILED at startup: " + rootMsg(e));
        }
    }

    static String rootMsg(Throwable t) {
        Throwable r = t;
        while (r.getCause() != null) r = r.getCause();
        return r.getClass().getSimpleName() + ": " + r.getMessage();
    }

    /** F. 제네릭 T 미해결 -> 타입이 다른 Handler bean이 모두 하나의 파이프라인에 연결됨 */
    static void scenarioF() throws Exception {
        title("F. unresolved generic T: Handler<String> + Handler<Integer> beans");
        AnnotationConfigApplicationContext c = ctx(Map.of("LMAX.list.size", "1", "LMAX.buffer.multiplier", "1"), MixedGenericConfig.class);
        @SuppressWarnings("unchecked") StreamManager<Object> mgr = c.getBean(StreamManager.class);
        mgr.getNextStream().publishInitialEvent("hello");
        awaitDrained(streams(c), 5_000);
        System.out.println("published 1 String event -> stringHandler calls=" + MixedGenericConfig.stringCalls.get()
                + ", integerHandler calls=" + MixedGenericConfig.intCalls.get()
                + ", integerHandler error=" + MixedGenericConfig.intError.get());
        c.close();
    }

    /** G. ThreadLocal round-robin 분배 편향 */
    static void scenarioG() throws Exception {
        title("G. ThreadLocal round-robin distribution (list.size=4)");
        HANDLERS = List.of(new NoopHandler());
        AnnotationConfigApplicationContext c = ctx(Map.of("LMAX.list.size", "4", "LMAX.buffer.multiplier", "1"), ListConfig.class);
        @SuppressWarnings("unchecked") StreamManager<Object> mgr = c.getBean(StreamManager.class);
        for (int i = 0; i < 400; i++) { Thread t = new Thread(() -> mgr.getNextStream().publishInitialEvent("x")); t.start(); t.join(); }
        System.out.println("400 short-lived threads x 1 event  -> per-stream counts " + perStream(streams(c)));
        c.close();

        c = ctx(Map.of("LMAX.list.size", "4", "LMAX.buffer.multiplier", "1"), ListConfig.class);
        @SuppressWarnings("unchecked") StreamManager<Object> mgr2 = c.getBean(StreamManager.class);
        ExecutorService ex = Executors.newFixedThreadPool(4);
        for (int i = 0; i < 400; i++) ex.submit(() -> mgr2.getNextStream().publishInitialEvent("x"));
        ex.shutdown(); ex.awaitTermination(5, TimeUnit.SECONDS);
        System.out.println("pool(4) x 400 tasks               -> per-stream counts " + perStream(streams(c)));
        c.close();
    }

    static String perStream(Stream<?>[] ss) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < ss.length; i++) sb.append(i == 0 ? "" : ", ").append(ss[i].getRingBuffer().getCursor() + 1);
        return sb.append("]").toString();
    }
}
