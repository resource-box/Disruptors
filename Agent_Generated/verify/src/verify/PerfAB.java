package verify;
import java.util.Arrays;
/** 1.0.1 / 1.1.0 공통 API(new Stream(h,m), StreamManager(arr), stop())만 사용하는 처리량 A/B. 7회 median. */
public class PerfAB {
    public static void main(String[] a) throws Exception {
        Perf.runTp("warm-up", 4, 1, 16, false, 4, 500_000);
        int[][] cs = {{4, 1, 16}, {1, 1, 16}, {4, 3, 16}};
        for (int[] c : cs) {
            double[] r = new double[7];
            for (int i = 0; i < r.length; i++) r[i] = Perf.runTp("", c[0], c[1], c[2], false, 4, 500_000);
            Arrays.sort(r);
            System.out.printf("[%s] S=%d H=%d m=%d sleeping  median %6.2f  p25 %6.2f  p75 %6.2f M ev/s%n", a[0], c[0], c[1], c[2], r[3], r[1], r[5]);
        }
        System.exit(0);
    }
}
