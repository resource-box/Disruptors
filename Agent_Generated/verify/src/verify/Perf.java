package verify;

import com.lmax.disruptor.*;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;
import com.resourcebox.Disruptors.Event;
import com.resourcebox.Disruptors.Handler;
import com.resourcebox.Disruptors.Stream;
import com.resourcebox.Disruptors.StreamManager;

import java.lang.management.ManagementFactory;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * 성능 측정 (I1~I4). 현재 구조(Stream/StreamManager, SleepingWaitStrategy 고정)는 라이브러리 클래스를 그대로 사용하고,
 * 대기 전략 비교용으로만 동일 토폴로지의 raw Disruptor를 만든다.
 */
public class Perf {

    static final com.sun.management.OperatingSystemMXBean OS =
            (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();

    public static void main(String[] args) throws Exception {
        System.out.println("JDK " + Runtime.version() + ", os=" + System.getProperty("os.name") + ", cpus=" + Runtime.getRuntime().availableProcessors());
        parkGranularity();
        idleCpu();
        sparseLatency();
        throughput();
        System.out.println("DONE");
        System.exit(0);
    }

    // ------------------------------------------------------------------ I1
    static void parkGranularity() {
        System.out.println("\n=== I1. LockSupport.parkNanos actual duration (2000 samples, us)");
        for (long ns : new long[]{1, 100}) {
            for (int i = 0; i < 200; i++) LockSupport.parkNanos(ns);
            long[] d = new long[2000];
            for (int i = 0; i < d.length; i++) { long t = System.nanoTime(); LockSupport.parkNanos(ns); d[i] = System.nanoTime() - t; }
            System.out.println("parkNanos(" + ns + "): " + pct(d, 1000.0, "us"));
        }
    }

    // ------------------------------------------------------------------ I2
    static void idleCpu() throws Exception {
        System.out.println("\n=== I2. idle CPU (no events, 5s window after 1s settle) - cores used = cpuTime/wallTime");
        System.out.printf("%-48s %s%n", "baseline (no disruptor)", idleMeasure(() -> null));
        System.out.printf("%-48s %s%n", "library  S=8,H=1  Sleeping  (8 threads)", idleMeasure(() -> libStreams(8, 1, 1)));
        System.out.printf("%-48s %s%n", "library  S=4,H=3  Sleeping  (16 threads)", idleMeasure(() -> libStreams(4, 3, 1)));
        System.out.printf("%-48s %s%n", "raw      S=8,H=1  Blocking  (8 threads)", idleMeasure(() -> raws(8, new BlockingWaitStrategy())));
        System.out.printf("%-48s %s%n", "raw      S=8,H=1  LiteBlocking (8 threads)", idleMeasure(() -> raws(8, new LiteBlockingWaitStrategy())));
        System.out.printf("%-48s %s%n", "raw      S=8,H=1  Yielding  (8 threads)", idleMeasure(() -> raws(8, new YieldingWaitStrategy())));
    }

    interface Setup { Object start() throws Exception; }

    static String idleMeasure(Setup s) throws Exception {
        Object handle = s.start();
        Thread.sleep(1000);
        long c0 = OS.getProcessCpuTime(), w0 = System.nanoTime();
        Thread.sleep(5000);
        long c1 = OS.getProcessCpuTime(), w1 = System.nanoTime();
        stopAll(handle);
        Thread.sleep(300);
        return String.format("%.3f cores", (c1 - c0) / (double) (w1 - w0));
    }

    @SuppressWarnings("unchecked")
    static Stream<Object>[] libStreams(int s, int h, int multiplier) {
        List<Handler<Object>> hs = new ArrayList<>();
        for (int i = 0; i < h; i++) hs.add(new Verify.NoopHandler());
        Stream<Object>[] arr = new Stream[s];
        for (int i = 0; i < s; i++) arr[i] = new Stream<>(hs, multiplier);
        return arr;
    }

    @SuppressWarnings("unchecked")
    static List<Disruptor<Event<Object>>> raws(int s, WaitStrategy ws) {
        List<Disruptor<Event<Object>>> l = new ArrayList<>();
        for (int i = 0; i < s; i++) {
            Disruptor<Event<Object>> d = new Disruptor<>(Event::new, 1024, DaemonThreadFactory.INSTANCE, ProducerType.MULTI, ws);
            d.handleEventsWith((e, seq, eob) -> { });
            d.start();
            l.add(d);
        }
        return l;
    }

    @SuppressWarnings("unchecked")
    static void stopAll(Object handle) throws Exception {
        if (handle instanceof Stream<?>[] arr) for (Stream<?> st : arr) st.stop();
        else if (handle instanceof List<?> l) for (Object o : l) ((Disruptor<Event<Object>>) o).shutdown();
    }

    // ------------------------------------------------------------------ I3
    /** 마지막 핸들러에서 publish -> 처리 지연을 기록 */
    public static class LatencyHandler extends Handler<Object> {
        final long[] lat; int idx;
        LatencyHandler(int n) { lat = new long[n]; }
        @Override protected void process(Event<Object> e) { if (idx < lat.length) lat[idx++] = System.nanoTime() - ((long[]) e.getData())[0]; }
    }

    static void sparseLatency() throws Exception {
        final int n = 300;
        System.out.println("\n=== I3. sparse-event latency publish->handler (1 event / ~10ms sleep gap, " + n + " samples, 1 producer, S=1)");
        // library, H=1
        {
            LatencyHandler lh = new LatencyHandler(n);
            Stream<Object> s = new Stream<>(List.of(lh), 1);
            for (int i = 0; i < n; i++) { s.publishInitialEvent(new long[]{System.nanoTime()}); Thread.sleep(10); }
            Thread.sleep(50);
            System.out.printf("%-44s %s%n", "library H=1 Sleeping", pct(lh.lat, 1000.0, "us"));
            s.stop();
        }
        // library, H=3 chain (+clearing)
        {
            LatencyHandler lh = new LatencyHandler(n);
            Stream<Object> s = new Stream<>(List.of(new Verify.NoopHandler(), new Verify.NoopHandler(), lh), 1);
            for (int i = 0; i < n; i++) { s.publishInitialEvent(new long[]{System.nanoTime()}); Thread.sleep(10); }
            Thread.sleep(50);
            System.out.printf("%-44s %s%n", "library H=3 chain Sleeping (end-to-end)", pct(lh.lat, 1000.0, "us"));
            s.stop();
        }
        for (WaitStrategy ws : new WaitStrategy[]{new BlockingWaitStrategy(), new LiteBlockingWaitStrategy(), new YieldingWaitStrategy()}) {
            LatencyHandler lh = new LatencyHandler(n);
            Disruptor<Event<Object>> d = new Disruptor<>(Event::new, 1024, DaemonThreadFactory.INSTANCE, ProducerType.MULTI, ws);
            d.handleEventsWith(lh);
            d.start();
            RingBuffer<Event<Object>> rb = d.getRingBuffer();
            for (int i = 0; i < n; i++) {
                long t = System.nanoTime();
                long seq = rb.next();
                try { rb.get(seq).setData(new long[]{t}); } finally { rb.publish(seq); }
                Thread.sleep(10);
            }
            Thread.sleep(50);
            System.out.printf("%-44s %s%n", "raw H=1 " + ws.getClass().getSimpleName(), pct(lh.lat, 1000.0, "us"));
            d.shutdown();
        }
    }

    // ------------------------------------------------------------------ I4
    public static class SharedCounterHandler extends Handler<Object> {
        final AtomicLong c = new AtomicLong();
        @Override protected void process(Event<Object> e) { c.incrementAndGet(); }
    }

    static void throughput() throws Exception {
        final int producers = 4, perProducer = 500_000;
        System.out.println("\n=== I4. throughput via StreamManager (" + producers + " producers x " + perProducer
                + " events, noop handlers, median of 3 runs after warm-up)");
        runTp("warm-up", 4, 1, 16, false, producers, perProducer);
        Object[][] cases = {
                {"S=1 H=1 multiplier=1  (buffer 1024)", 1, 1, 1, false},
                {"S=1 H=1 multiplier=16 (buffer 16384)", 1, 1, 16, false},
                {"S=4 H=1 multiplier=1", 4, 1, 1, false},
                {"S=4 H=1 multiplier=16", 4, 1, 16, false},
                {"S=1 H=3 multiplier=16 (+clearing = 4 thr)", 1, 3, 16, false},
                {"S=4 H=3 multiplier=16 (+clearing = 16 thr)", 4, 3, 16, false},
                {"S=4 H=1 multiplier=16 shared AtomicLong hdl", 4, 1, 16, true},
        };
        for (Object[] c : cases) {
            double[] r = new double[3];
            for (int i = 0; i < 3; i++) r[i] = runTp((String) c[0], (int) c[1], (int) c[2], (int) c[3], (boolean) c[4], producers, perProducer);
            Arrays.sort(r);
            System.out.printf("%-46s median %6.2f M ev/s  (runs: %.2f / %.2f / %.2f)%n", c[0], r[1], r[0], r[1], r[2]);
        }
    }

    @SuppressWarnings("unchecked")
    static double runTp(String label, int s, int h, int mult, boolean shared, int producers, int perProducer) throws Exception {
        List<Handler<Object>> hs = new ArrayList<>();
        if (shared) hs.add(new SharedCounterHandler());
        else for (int i = 0; i < h; i++) hs.add(new Verify.NoopHandler());
        Stream<Object>[] arr = new Stream[s];
        for (int i = 0; i < s; i++) arr[i] = new Stream<>(hs, mult);
        StreamManager<Object> mgr = new StreamManager<>(arr);
        Object payload = new Object();
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService ex = Executors.newFixedThreadPool(producers);
        List<Future<?>> fs = new ArrayList<>();
        for (int p = 0; p < producers; p++) fs.add(ex.submit(() -> { go.await(); for (int i = 0; i < perProducer; i++) mgr.getNextStream().publishInitialEvent(payload); return null; }));
        Thread.sleep(200);
        long t0 = System.nanoTime();
        go.countDown();
        for (Future<?> f : fs) f.get();
        if (!Verify.awaitDrained(arr, 120_000)) throw new IllegalStateException("not drained: " + label);
        long t1 = System.nanoTime();
        ex.shutdown();
        for (Stream<Object> st : arr) st.stop();
        Thread.sleep(100);
        return (double) producers * perProducer / ((t1 - t0) / 1e9) / 1e6;
    }

    // ------------------------------------------------------------------ util
    static String pct(long[] v, double div, String unit) {
        long[] a = v.clone();
        Arrays.sort(a);
        return String.format("p50=%.1f%s p90=%.1f%s p99=%.1f%s max=%.1f%s", a[(int) (a.length * 0.50)] / div, unit, a[(int) (a.length * 0.90)] / div, unit,
                a[Math.min(a.length - 1, (int) (a.length * 0.99))] / div, unit, a[a.length - 1] / div, unit);
    }
}
