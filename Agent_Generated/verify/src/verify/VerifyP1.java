package verify;

import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.WaitStrategy;
import com.resourcebox.Disruptors.Event;
import com.resourcebox.Disruptors.Handler;
import com.resourcebox.Disruptors.Stream;
import com.resourcebox.Disruptors.StreamManager;
import com.resourcebox.Disruptors.WaitStrategyType;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.lang.reflect.Field;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/**
 * 1.1.0 P1 적용 검증 (DESIGN_P1.md §5). 각 항목을 PASS/FAIL로 출력한다.
 * 라이브러리 로그(Commons Logging → spring-jcl → JUL)를 JUL 핸들러로 수집해 로그 건수도 확인한다.
 */
public class VerifyP1 {

    static int pass, fail;
    static final List<LogRecord> LOGS = new CopyOnWriteArrayList<>();

    static void check(String name, boolean ok, String detail) {
        if (ok) pass++; else fail++;
        System.out.println((ok ? "PASS " : "FAIL ") + name + " | " + detail);
    }

    static long logCount(String loggerSuffix, Level level, String contains) {
        return LOGS.stream().filter(r -> r.getLoggerName() != null && r.getLoggerName().endsWith(loggerSuffix)
                && r.getLevel().equals(level) && (contains == null || String.valueOf(r.getMessage()).contains(contains))).count();
    }

    /** 현재 살아 있는 스레드 스냅샷 */
    static Set<Thread> snapshot() { return new HashSet<>(Thread.getAllStackTraces().keySet()); }

    /** 스냅샷 이후 새로 생긴 Disruptor 처리 스레드 (DaemonThreadFactory → 이름 "Thread-N") */
    static List<Thread> newThreads(Set<Thread> before) {
        List<Thread> l = new ArrayList<>();
        for (Thread t : Thread.getAllStackTraces().keySet()) if (!before.contains(t) && t.getName().startsWith("Thread-")) l.add(t);
        return l;
    }

    static long alive(List<Thread> ts) { return ts.stream().filter(Thread::isAlive).count(); }

    @SuppressWarnings("unchecked")
    static StreamManager<Object> mgr(AnnotationConfigApplicationContext c) { return c.getBean(StreamManager.class); }

    static Map<String, Object> props(String... kv) {
        Map<String, Object> m = new HashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put(kv[i], kv[i + 1]);
        return m;
    }

    public static class ThrowingHandler extends Handler<Object> {
        final AtomicLong seen = new AtomicLong();
        final long throwEvery;   // 1 = 매 이벤트, 10 = 10번째 이벤트 한 번만
        ThrowingHandler(long throwEvery) { this.throwEvery = throwEvery; }
        @Override protected void process(Event<Object> e) {
            long n = seen.incrementAndGet();
            if (throwEvery == 1 || n == throwEvery) throw new IllegalStateException("simulated failure #" + n);
        }
    }

    public static void main(String[] args) throws Exception {
        Logger root = Logger.getLogger("");
        root.addHandler(new java.util.logging.Handler() {
            @Override public void publish(LogRecord r) { LOGS.add(r); }
            @Override public void flush() { }
            @Override public void close() { }
        });
        // 콘솔 출력 억제 (기본 ConsoleHandler 제거) — 수집만 한다.
        for (java.util.logging.Handler h : root.getHandlers()) if (h instanceof java.util.logging.ConsoleHandler) root.removeHandler(h);

        System.out.println("JDK " + Runtime.version() + ", Spring " + org.springframework.core.SpringVersion.getVersion());
        exceptionContinues();
        exceptionLogThrottle();
        drainOnClose();
        shutdownTimeout();
        configValidation();
        waitStrategy();
        lifecycle();
        legacyConstructor();
        System.out.println();
        System.out.println("RESULT pass=" + pass + " fail=" + fail);
        System.exit(fail == 0 ? 0 : 1);
    }

    /** U1: 예외 1건 후에도 처리 계속, 생산자 블로킹 없음 */
    static void exceptionContinues() throws Exception {
        ThrowingHandler h = new ThrowingHandler(10);
        Verify.HANDLERS = List.of(h);
        LOGS.clear();
        AnnotationConfigApplicationContext c = Verify.ctx(props("LMAX.list.size", "1", "LMAX.buffer.multiplier", "1"), Verify.ListConfig.class);
        StreamManager<Object> m = mgr(c);
        Thread producer = new Thread(() -> { for (int i = 0; i < 3000; i++) m.getNextStream().publishInitialEvent(i); }, "producer");
        producer.setDaemon(true);
        producer.start();
        producer.join(5000);
        boolean drained = Verify.awaitDrained(Verify.streams(c), 5000);
        long exCount = Verify.streams(c)[0].getExceptionCount();
        check("U1 exception does not stop processing", !producer.isAlive() && drained && h.seen.get() == 3000 && exCount == 1,
                "producer finished=" + !producer.isAlive() + ", handler saw=" + h.seen.get() + "/3000, exceptionCount=" + exCount);
        check("U1 exception logged once", logCount("LoggingExceptionHandler", Level.SEVERE, "sequence 9") == 1,
                "ERROR logs=" + logCount("LoggingExceptionHandler", Level.SEVERE, null));
        c.close();
    }

    /** U1 보완: 모든 이벤트가 실패해도 로그는 10초당 1건 */
    static void exceptionLogThrottle() throws Exception {
        ThrowingHandler h = new ThrowingHandler(1);
        Verify.HANDLERS = List.of(h);
        LOGS.clear();
        AnnotationConfigApplicationContext c = Verify.ctx(props("LMAX.list.size", "1", "LMAX.buffer.multiplier", "16"), Verify.ListConfig.class);
        StreamManager<Object> m = mgr(c);
        long t0 = System.nanoTime();
        for (int i = 0; i < 100_000; i++) m.getNextStream().publishInitialEvent(i);
        Verify.awaitDrained(Verify.streams(c), 10_000);
        long ms = (System.nanoTime() - t0) / 1_000_000;
        long exCount = Verify.streams(c)[0].getExceptionCount();
        long logs = logCount("LoggingExceptionHandler", Level.SEVERE, null);
        check("U1 log throttled under continuous failures", exCount == 100_000 && logs >= 1 && logs <= 1 + ms / 10_000 + 1,
                "exceptionCount=" + exCount + ", ERROR logs=" + logs + " in " + ms + "ms");
        c.close();
    }

    /** U2: close 시 남은 이벤트 처리 후 정지, 스레드 정리 */
    static void drainOnClose() throws Exception {
        Verify.SlowHandler h = new Verify.SlowHandler();
        Verify.HANDLERS = List.of(h);
        LOGS.clear();
        Set<Thread> before = snapshot();
        AnnotationConfigApplicationContext c = Verify.ctx(props("LMAX.list.size", "1", "LMAX.buffer.multiplier", "1"), Verify.ListConfig.class);
        List<Thread> started = newThreads(before);
        StreamManager<Object> m = mgr(c);
        for (int i = 0; i < 1000; i++) m.getNextStream().publishInitialEvent(i);
        long t0 = System.nanoTime();
        c.close();
        long closeMs = (System.nanoTime() - t0) / 1_000_000;
        long atClose = h.processed.get();
        Thread.sleep(300);
        check("U2 close drains all events", atClose == 1000, "processed at close=" + atClose + "/1000, close took " + closeMs + "ms");
        check("U2 threads released after close", started.size() == 1 && alive(started) == 0,
                "threads started=" + started.size() + ", alive 300ms after close=" + alive(started));
        boolean rejected;
        try { m.getNextStream().publishInitialEvent(1); rejected = false; } catch (IllegalStateException e) { rejected = true; }
        check("U2 publish after close rejected", rejected, "IllegalStateException=" + rejected);
    }

    /** U2: 종료 타임아웃 초과 시 halt + 미처리 건수 로그 */
    static void shutdownTimeout() throws Exception {
        Verify.SlowHandler h = new Verify.SlowHandler();
        Verify.HANDLERS = List.of(h);
        LOGS.clear();
        AnnotationConfigApplicationContext c = Verify.ctx(props("LMAX.list.size", "1", "LMAX.buffer.multiplier", "1",
                "LMAX.shutdown.timeout.ms", "100"), Verify.ListConfig.class);
        StreamManager<Object> m = mgr(c);
        for (int i = 0; i < 1000; i++) m.getNextStream().publishInitialEvent(i);
        long t0 = System.nanoTime();
        c.close();
        long closeMs = (System.nanoTime() - t0) / 1_000_000;
        long atClose = h.processed.get();
        Optional<LogRecord> warn = LOGS.stream().filter(r -> r.getLoggerName().endsWith("StreamManager") && r.getLevel() == Level.WARNING).findFirst();
        check("U2 shutdown bounded by timeout", closeMs >= 100 && closeMs < 1000 && atClose > 0 && atClose < 1000,
                "close took " + closeMs + "ms (timeout 100ms), processed at close=" + atClose);
        check("U2 unprocessed count logged", warn.isPresent() && warn.get().getMessage().contains("not confirmed as processed"),
                warn.map(LogRecord::getMessage).orElse("no WARN"));
        Thread.sleep(500);
        System.out.println("      info: processed 500ms after close=" + h.processed.get()
                + " (after halt(), the batch in progress is still finished by the processor thread)");
    }

    /** U6: 설정 검증 메시지에 키 이름 포함 */
    static void configValidation() {
        Verify.HANDLERS = List.of(new Verify.NoopHandler());
        String[][] cases = {
                {"LMAX.buffer.multiplier", "3", "LMAX.buffer.multiplier"},
                {"LMAX.buffer.multiplier", "0", "LMAX.buffer.multiplier"},
                {"LMAX.buffer.multiplier", "2097152", "LMAX.buffer.multiplier"},
                {"LMAX.list.size", "0", "LMAX.list.size"},
                {"LMAX.wait.strategy", "foo", "LMAX.wait.strategy"},
                {"LMAX.shutdown.timeout.ms", "-1", "LMAX.shutdown.timeout.ms"},
        };
        for (String[] cs : cases) {
            Map<String, Object> p = props("LMAX.list.size", "1", "LMAX.buffer.multiplier", "1");
            p.put(cs[0], cs[1]);
            String msg;
            try { Verify.ctx(p, Verify.ListConfig.class).close(); msg = "started OK"; }
            catch (Exception e) { msg = Verify.rootMsg(e); }
            check("U6 " + cs[0] + "=" + cs[1], msg.contains(cs[2]) && msg.startsWith("IllegalArgumentException"), msg);
        }
        Map<String, Object> ok = props("LMAX.list.size", "2", "LMAX.buffer.multiplier", "2", "LMAX.wait.strategy", " Lite_Blocking ");
        String msg;
        try { Verify.ctx(ok, Verify.ListConfig.class).close(); msg = "started OK"; } catch (Exception e) { msg = Verify.rootMsg(e); }
        check("U6 valid values accepted (wait.strategy=' Lite_Blocking ')", msg.equals("started OK"), msg);
    }

    /** U9: 대기 전략이 실제로 적용되는지 (RingBuffer → Sequencer → waitStrategy 필드 확인) */
    static void waitStrategy() throws Exception {
        Verify.HANDLERS = List.of(new Verify.NoopHandler());
        AnnotationConfigApplicationContext c = Verify.ctx(props("LMAX.list.size", "2", "LMAX.buffer.multiplier", "1",
                "LMAX.wait.strategy", "blocking"), Verify.ListConfig.class);
        Stream<Object>[] ss = Verify.streams(c);
        WaitStrategy w0 = waitStrategyOf(ss[0].getRingBuffer()), w1 = waitStrategyOf(ss[1].getRingBuffer());
        check("U9 wait.strategy=blocking applied per stream", w0 instanceof BlockingWaitStrategy && w1 instanceof BlockingWaitStrategy && w0 != w1,
                w0.getClass().getSimpleName() + " / " + w1.getClass().getSimpleName() + ", distinct instances=" + (w0 != w1));
        c.close();
        Verify.HANDLERS = List.of(new Verify.NoopHandler());
        c = Verify.ctx(props("LMAX.list.size", "1", "LMAX.buffer.multiplier", "1"), Verify.ListConfig.class);
        WaitStrategy d = waitStrategyOf(Verify.streams(c)[0].getRingBuffer());
        check("U9 default wait strategy unchanged (sleeping)", d.getClass().getSimpleName().equals("SleepingWaitStrategy"), d.getClass().getSimpleName());
        c.close();
        check("U9 WaitStrategyType.from parsing", WaitStrategyType.from("BLOCKING") == WaitStrategyType.BLOCKING
                && WaitStrategyType.from("lite-blocking") == WaitStrategyType.LITE_BLOCKING, "BLOCKING, lite-blocking");
    }

    static WaitStrategy waitStrategyOf(RingBuffer<?> rb) throws Exception {
        Field sf = findField(rb.getClass(), "sequencer");
        sf.setAccessible(true);
        Object seq = sf.get(rb);
        Field wf = findField(seq.getClass(), "waitStrategy");
        wf.setAccessible(true);
        return (WaitStrategy) wf.get(seq);
    }

    static Field findField(Class<?> c, String name) throws NoSuchFieldException {
        for (Class<?> k = c; k != null; k = k.getSuperclass()) {
            try { return k.getDeclaredField(name); } catch (NoSuchFieldException ignored) { }
        }
        throw new NoSuchFieldException(name);
    }

    /** SmartLifecycle: refresh 완료 시 시작, 재시작 미지원 */
    static void lifecycle() throws Exception {
        Verify.HANDLERS = List.of(new Verify.NoopHandler(), new Verify.NoopHandler());
        Set<Thread> before = snapshot();
        AnnotationConfigApplicationContext c = Verify.ctx(props("LMAX.list.size", "3", "LMAX.buffer.multiplier", "1"), Verify.ListConfig.class);
        StreamManager<Object> m = mgr(c);
        List<Thread> started = newThreads(before);
        check("lifecycle started on refresh", m.isRunning() && started.size() == 9 && m.getPhase() == StreamManager.PHASE,
                "running=" + m.isRunning() + ", threads=" + started.size() + " (3 x (2+1)), phase=" + m.getPhase());
        c.stop();
        Thread.sleep(300);
        check("lifecycle stop() via context.stop()", !m.isRunning() && alive(started) == 0,
                "running=" + m.isRunning() + ", threads alive 300ms after stop=" + alive(started));
        String msg;
        try { c.start(); msg = "restarted"; } catch (Exception e) { msg = Verify.rootMsg(e); }
        check("lifecycle restart rejected", msg.contains("cannot be restarted"), msg);
        c.close();
    }

    /** 기존 생성자 호환: new Stream(handlers, m)은 즉시 시작, stop()은 기본 타임아웃으로 반환 */
    static void legacyConstructor() throws Exception {
        // start 직후 즉시 stop 하는 경쟁 상태를 20회 반복 확인 (Disruptor.shutdown()을 쓰면 처리 0건으로 끝나던 경우)
        int okRuns = 0;
        long minProcessed = Long.MAX_VALUE, maxMs = 0;
        for (int run = 0; run < 20; run++) {
            Verify.SlowHandler h = new Verify.SlowHandler();
            Stream<Object> s = new Stream<>(List.of(h), 1);
            for (int i = 0; i < 100; i++) s.publishInitialEvent(i);
            long t0 = System.nanoTime();
            s.stop();
            maxMs = Math.max(maxMs, (System.nanoTime() - t0) / 1_000_000);
            minProcessed = Math.min(minProcessed, h.processed.get());
            if (h.processed.get() == 100) okRuns++;
        }
        check("legacy new Stream(handlers, m) auto-starts; immediate stop() drains (20 runs)", okRuns == 20,
                "runs fully drained=" + okRuns + "/20, min processed=" + minProcessed + "/100, max stop() time=" + maxMs + "ms");
        boolean nullRejected;
        try { new StreamManager<Object>(new Stream[0]); nullRejected = false; } catch (IllegalArgumentException e) { nullRejected = e.getMessage().contains("LMAX.list.size"); }
        check("StreamManager rejects empty stream array", nullRejected, "IllegalArgumentException mentions LMAX.list.size=" + nullRejected);
    }
}
