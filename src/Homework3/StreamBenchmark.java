import java.util.ArrayList;
import java.util.List;

/**
 * Homework 3, Part 1 - "Extend the benchmark". Entry point: only calls the other classes.
 *
 *   BenchmarkConfig  constants and -D options          TxnFactory   creates the mixed workload (task 1.1)
 *   Database         create / load / count the table   Worker       one thread = one connection, runs to commit
 *   StreamRunner     constant-backlog stream (1.2)     Stats        counters;  Snapshot = counters at one moment
 *   Report           console output, speed-up, CSV     BenchmarkResult  one run's numbers
 *
 * Settings (all via -D&lt;name&gt;=&lt;value&gt;):
 *   threads   worker threads, comma list = sweep          (default 4)
 *   backlog   transactions in the system, comma list      (default max(100, 4*threads))
 *   warmup    warm-up seconds, not measured               (default 5)
 *   duration  measurement window in seconds               (default 30)
 *   verbose   print the result of every read transaction  (default true for a single run, false for sweeps)
 *   ticks     print one status line per second            (default true for a single run, false for sweeps)
 *   csv       CSV file for the results, "none" to disable (default benchmark_results.csv)
 *   seed      seed of the random generator                (default 123456)
 *
 * Needs the environment variable DB_PASSWORD (see ConnectionFactory).
 */
public class StreamBenchmark {

    public static void main(String[] args) throws Exception {
        BenchmarkConfig config = BenchmarkConfig.fromSystemProperties();
        System.out.println("Hardware threads (availableProcessors): " + Runtime.getRuntime().availableProcessors());

        List<BenchmarkResult> results = new ArrayList<>();
        for (int threads : config.threadList) {
            for (int backlog : config.backlogsFor(threads)) {
                BenchmarkResult r = StreamRunner.run(threads, backlog, config.verbose, config.ticks);   // 1.1 + 1.2 + 1.3
                Report.printResult(r);
                results.add(r);
            }
        }

        Report.computeSpeedup(results);
        if (results.size() > 1) Report.printSummary(results);
        if (!"none".equals(config.csv)) {
            Report.writeCsv(config.csv, results);
            System.out.println("Results appended to " + config.csv);
        }
    }
}
