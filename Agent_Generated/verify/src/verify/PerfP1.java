package verify;

import com.resourcebox.Disruptors.Handler;
import com.resourcebox.Disruptors.Stream;
import com.resourcebox.Disruptors.StreamManager;
import com.resourcebox.Disruptors.WaitStrategyType;

import java.util.*;
import java.util.concurrent.*;

/**
 * 1.1.0 처리량 회귀 확인 (보고서 I4와 같은 조건) + 설정으로 선택한 대기 전략의 효과 (library 경로).
 * 생산자 4개 x 500,000건, noop 핸들러, 워밍업 1회 후 3회 median.
 */
public class PerfP1 {

    public static void main(String[] args) throws Exception {
        System.out.println("JDK " + Runtime.version() + ", cpus=" + Runtime.getRuntime().availableProcessors());
        run(4, 1, 16, WaitStrategyType.SLEEPING);   // warm-up
        Object[][] cases = {
                {1, 1, 1, WaitStrategyType.SLEEPING},
                {1, 1, 16, WaitStrategyType.SLEEPING},
                {4, 1, 16, WaitStrategyType.SLEEPING},
                {1, 3, 16, WaitStrategyType.SLEEPING},
                {4, 3, 16, WaitStrategyType.SLEEPING},
                {1, 3, 16, WaitStrategyType.BLOCKING},
                {4, 3, 16, WaitStrategyType.BLOCKING},
                {4, 1, 16, WaitStrategyType.BLOCKING},
        };
        for (Object[] c : cases) {
            double[] r = new double[3];
            for (int i = 0; i < 3; i++) r[i] = run((int) c[0], (int) c[1], (int) c[2], (WaitStrategyType) c[3]);
            Arrays.sort(r);
            System.out.printf("S=%d H=%d multiplier=%-2d %-9s median %6.2f M ev/s (runs: %.2f / %.2f / %.2f)%n",
                    c[0], c[1], c[2], ((WaitStrategyType) c[3]).value(), r[1], r[0], r[1], r[2]);
        }
        System.exit(0);
    }

    @SuppressWarnings("unchecked")
    static double run(int s, int h, int mult, WaitStrategyType ws) throws Exception {
        List<Handler<Object>> hs = new ArrayList<>();
        for (int i = 0; i < h; i++) hs.add(new Verify.NoopHandler());
        Stream<Object>[] arr = new Stream[s];
        for (int i = 0; i < s; i++) arr[i] = new Stream<>(hs, mult, ws, false);
        StreamManager<Object> mgr = new StreamManager<>(arr);
        mgr.start();
        Object payload = new Object();
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService ex = Executors.newFixedThreadPool(4);
        List<Future<?>> fs = new ArrayList<>();
        for (int p = 0; p < 4; p++) fs.add(ex.submit(() -> { go.await(); for (int i = 0; i < 500_000; i++) mgr.getNextStream().publishInitialEvent(payload); return null; }));
        Thread.sleep(200);
        long t0 = System.nanoTime();
        go.countDown();
        for (Future<?> f : fs) f.get();
        if (!Verify.awaitDrained(arr, 120_000)) throw new IllegalStateException("not drained");
        long t1 = System.nanoTime();
        ex.shutdown();
        mgr.stop();
        Thread.sleep(100);
        return 2_000_000 / ((t1 - t0) / 1e9) / 1e6;
    }
}
