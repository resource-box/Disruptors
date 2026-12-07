package verify;

import com.lmax.disruptor.*;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.EventHandlerGroup;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;
import com.resourcebox.Disruptors.ClearingEventHandler;
import com.resourcebox.Disruptors.Event;
import com.resourcebox.Disruptors.Handler;

import java.util.*;
import java.util.concurrent.*;
import java.util.function.Supplier;

/**
 * I5. Stream과 동일한 토폴로지(선형 체인 + H>1이면 Clearing, MULTI, 데몬 스레드)를 raw Disruptor로 만들고
 * 대기 전략만 바꿔 처리량/지연을 비교한다. (생산자 쪽 full 대기는 대기 전략과 무관하게 MultiProducerSequencer.next()의 parkNanos(1))
 */
public class Perf2 {

    public static void main(String[] args) throws Exception {
        System.out.println("JDK " + Runtime.version() + ", os=" + System.getProperty("os.name") + ", cpus=" + Runtime.getRuntime().availableProcessors());
        Map<String, Supplier<WaitStrategy>> wss = new LinkedHashMap<>();
        wss.put("Sleeping", SleepingWaitStrategy::new);
        wss.put("Blocking", BlockingWaitStrategy::new);
        wss.put("Yielding", YieldingWaitStrategy::new);

        System.out.println("\n=== I5-a. throughput, S=1, 4 producers x 500000, noop handlers (median of 3 after warm-up)");
        run(wss.get("Blocking"), 1, 16384, 4, 500_000); // warm-up
        int[][] topo = {{1, 1024}, {1, 16384}, {3, 16384}};
        for (int[] t : topo) {
            for (Map.Entry<String, Supplier<WaitStrategy>> e : wss.entrySet()) {
                double[] r = new double[3];
                for (int i = 0; i < 3; i++) r[i] = run(e.getValue(), t[0], t[1], 4, 500_000);
                Arrays.sort(r);
                System.out.printf("H=%d buffer=%-6d %-9s median %6.2f M ev/s (runs: %.2f / %.2f / %.2f)%n", t[0], t[1], e.getKey(), r[1], r[0], r[1], r[2]);
            }
        }

        System.out.println("\n=== I5-b. sparse latency, S=1, H=3 chain (+clearing), 1 event / ~10ms, 300 samples");
        for (Map.Entry<String, Supplier<WaitStrategy>> e : wss.entrySet()) {
            Perf.LatencyHandler lh = new Perf.LatencyHandler(300);
            Disruptor<Event<Object>> d = build(e.getValue().get(), List.of(new Verify.NoopHandler(), new Verify.NoopHandler(), lh), 1024);
            RingBuffer<Event<Object>> rb = d.getRingBuffer();
            for (int i = 0; i < 300; i++) {
                long t = System.nanoTime();
                long seq = rb.next();
                try { rb.get(seq).setData(new long[]{t}); } finally { rb.publish(seq); }
                Thread.sleep(10);
            }
            Thread.sleep(100);
            System.out.printf("H=3 %-9s %s%n", e.getKey(), Perf.pct(lh.lat, 1000.0, "us"));
            d.shutdown();
        }
        System.out.println("DONE");
        System.exit(0);
    }

    /** Stream 생성자와 같은 방식으로 체인 구성 */
    static Disruptor<Event<Object>> build(WaitStrategy ws, List<Handler<Object>> hs, int bufferSize) {
        Disruptor<Event<Object>> d = new Disruptor<>(Event::new, bufferSize, DaemonThreadFactory.INSTANCE, ProducerType.MULTI, ws);
        if (hs.size() > 1) {
            d.handleEventsWith(hs.get(0));
            for (int i = 1; i < hs.size(); i++) {
                EventHandlerGroup<Event<Object>> g = d.after(hs.get(i - 1)).handleEventsWith(hs.get(i));
                if (i == hs.size() - 1) g.then(new ClearingEventHandler<Object>());
            }
        } else {
            d.handleEventsWith(hs.get(0));
        }
        d.start();
        return d;
    }

    static double run(Supplier<WaitStrategy> ws, int h, int bufferSize, int producers, int perProducer) throws Exception {
        List<Handler<Object>> hs = new ArrayList<>();
        for (int i = 0; i < h; i++) hs.add(new Verify.NoopHandler());
        Disruptor<Event<Object>> d = build(ws.get(), hs, bufferSize);
        RingBuffer<Event<Object>> rb = d.getRingBuffer();
        Object payload = new Object();
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService ex = Executors.newFixedThreadPool(producers);
        List<Future<?>> fs = new ArrayList<>();
        for (int p = 0; p < producers; p++) fs.add(ex.submit(() -> {
            go.await();
            for (int i = 0; i < perProducer; i++) { long s = rb.next(); try { rb.get(s).setData(payload); } finally { rb.publish(s); } }
            return null;
        }));
        Thread.sleep(200);
        long t0 = System.nanoTime();
        go.countDown();
        for (Future<?> f : fs) f.get();
        long end = System.currentTimeMillis() + 120_000;
        while (rb.getMinimumGatingSequence() != rb.getCursor()) { if (System.currentTimeMillis() > end) throw new IllegalStateException("not drained"); Thread.onSpinWait(); }
        long t1 = System.nanoTime();
        ex.shutdown();
        d.shutdown();
        Thread.sleep(100);
        return (double) producers * perProducer / ((t1 - t0) / 1e9) / 1e6;
    }
}
