/** The outcome of one benchmark run (one thread count / backlog combination). */
public final class BenchmarkResult {
    int threads, backlog;
    double seconds, tps, utilization;
    long commits;
    long[] perType;
    double[] avgLatMs;
    long deadlocks, retries, other, abandoned;
    long rows, expectedRows;
    double speedup = Double.NaN, efficiency = Double.NaN;
}
