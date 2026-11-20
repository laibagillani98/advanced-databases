import java.util.Locale;

/** All fixed constants and the -D settings of the benchmark in one place. */
public final class BenchmarkConfig {

    // ---- fixed by the assignment
    public static final int NUM_TUPLES = 50000;          // do not change (assignment hint)
    public static final double MAX_VALUE = 50.0;
    public static final int NUM_QUERIES_PER_TASK = 3;

    // ---- workload mix: p < 0.6 read, < 0.7 insert, < 0.8 scan, otherwise write
    public static final double P_POINT_READ = 0.6;
    public static final double P_INSERT = 0.7;
    public static final double P_FULL_SCAN = 0.8;

    // ---- behaviour
    public static final int MAX_OTHER_RETRIES = 5;       // retries of non-deadlock errors before a transaction is abandoned
    public static final long SEED = Long.getLong("seed", 123456L);
    public static final int WARMUP_S = Integer.getInteger("warmup", 5);
    public static final int DURATION_S = Integer.getInteger("duration", 30);

    // ---- what to run (parsed from -D options in main)
    public final int[] threadList;      // -Dthreads=1,2,4,8,16
    public final int[] backlogList;     // -Dbacklog=1,2,4,8,100 (null = default per thread count)
    public final boolean verbose;       // print every read result
    public final boolean ticks;         // print one status line per second
    public final String csv;            // CSV file, "none" = off

    private BenchmarkConfig() {
        threadList = parseList(System.getProperty("threads", "1,2,1,2"));
        String bl = System.getProperty("backlog");
        backlogList = bl == null ? null : parseList(bl);
        boolean sweep = threadList.length > 1 || (backlogList != null && backlogList.length > 1);
        verbose = Boolean.parseBoolean(System.getProperty("verbose", String.valueOf(!sweep)));
        ticks = Boolean.parseBoolean(System.getProperty("ticks", String.valueOf(!sweep)));
        csv = System.getProperty("csv", "benchmark_results.csv");
    }

    public static BenchmarkConfig fromSystemProperties() {
        return new BenchmarkConfig();
    }

    /** Backlogs to test for a thread count: the given list, or max(100, 4 * threads). */
    public int[] backlogsFor(int threads) {
        return backlogList != null ? backlogList : new int[]{Math.max(100, 4 * threads)};
    }

    static int[] parseList(String s) {
        String[] parts = s.split(",");
        int[] a = new int[parts.length];
        for (int i = 0; i < a.length; i++) a[i] = Integer.parseInt(parts[i].trim());
        return a;
    }

    static String f(String fmt, Object... args) {
        return String.format(Locale.ROOT, fmt, args);
    }
}
