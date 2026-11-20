import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.util.List;

import static java.lang.Double.isNaN;

/** Everything that is printed or written to a file. */
public final class Report {

    private static String f(String fmt, Object... args) {
        return BenchmarkConfig.f(fmt, args);
    }

    /** One status line per second during a run (live demo). */
    static void printTick(int second, boolean warmup, Snapshot cur, Snapshot prev, int queued) {
        Snapshot d = cur.minus(prev);
        double sec = d.t / 1e9;
        System.out.println(f(">>> t=%3ds  %8.1f tx/s  read=%d insert=%d scan=%d write=%d  queued=%d  deadlocks=%d%s",
                second, d.totalCommits() / sec,
                d.commits[0], d.commits[1], d.commits[2], d.commits[3],
                queued, cur.deadlocks, warmup ? "  [warm-up]" : ""));
    }

    static void printResult(BenchmarkResult r) {
        System.out.println(f("\n===== RESULT: threads=%d backlog=%d =====", r.threads, r.backlog));
        System.out.println(f("Throughput:  %.1f committed tx/s  (%d commits in a %.1f s window)", r.tps, r.commits, r.seconds));
        StringBuilder mix = new StringBuilder("Mix:         ");
        StringBuilder lat = new StringBuilder("Avg latency:  ");
        for (TxnType ty : TxnType.values()) {
            int i = ty.ordinal();
            mix.append(f("%s %.1f%%  ", ty, 100.0 * r.perType[i] / Math.max(1, r.commits)));
            lat.append(f("%s %.2f ms  ", ty, r.avgLatMs[i]));
        }
        System.out.println(mix);
        System.out.println(lat);
        System.out.println(f("Worker utilization: %.1f%%   deadlocks=%d  restarts=%d  other failures=%d",
                100 * r.utilization, r.deadlocks, r.retries, r.other));
        System.out.println(f("Rows in table: %d (expected %d) %s", r.rows, r.expectedRows,
                r.rows == r.expectedRows ? "OK" : "MISMATCH"));
        if (r.abandoned > 0) {
            System.out.println(f("WARNING: %d transaction(s) were abandoned after repeated errors - this run is INVALID", r.abandoned));
        }
    }

    /** Table at the end of a sweep. */
    static void printSummary(List<BenchmarkResult> results) {
        System.out.println("\n===== SUMMARY =====");
        System.out.println("threads backlog      tx/s  speedup  efficiency  utilization  deadlocks");
        for (BenchmarkResult r : results) {
            String eff = isNaN(r.efficiency) ? "-" : f("%.0f%%", 100 * r.efficiency);
            System.out.println(f("%7d %7d %9.1f %8.2f %11s %11.1f%% %10d",
                    r.threads, r.backlog, r.tps, r.speedup, eff, 100 * r.utilization, r.deadlocks));
        }
        System.out.println("speedup = tx/s relative to the first row; efficiency = speedup / (threads / threads of first row),"
                + " shown only for rows with a different thread count");
    }

    /** Speed-up and efficiency relative to the first result. */
    static void computeSpeedup(List<BenchmarkResult> results) {
        BenchmarkResult base = results.get(0);
        for (BenchmarkResult r : results) {
            r.speedup = r.tps / base.tps;
            r.efficiency = r.threads == base.threads ? Double.NaN : r.speedup / ((double) r.threads / base.threads);
        }
    }

    /** Appends the results to a CSV file (header only if the file is new). */
    static void writeCsv(String file, List<BenchmarkResult> results) throws IOException {
        boolean header = !new File(file).exists();
        try (PrintWriter w = new PrintWriter(new FileWriter(file, true))) {
            if (header) {
                w.println("threads,backlog,window_s,tx_per_s,commits,point_read,insert,full_scan,write,"
                        + "lat_ms_read,lat_ms_insert,lat_ms_scan,lat_ms_write,utilization,deadlocks,restarts,other_failures");
            }
            for (BenchmarkResult r : results) {
                w.println(f("%d,%d,%.1f,%.2f,%d,%d,%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%d,%d,%d",
                        r.threads, r.backlog, r.seconds, r.tps, r.commits,
                        r.perType[0], r.perType[1], r.perType[2], r.perType[3],
                        r.avgLatMs[0], r.avgLatMs[1], r.avgLatMs[2], r.avgLatMs[3],
                        r.utilization, r.deadlocks, r.retries, r.other));
            }
        }
    }
}
