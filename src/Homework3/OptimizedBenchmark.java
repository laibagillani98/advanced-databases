import java.io.BufferedOutputStream;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.PrintStream;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Homework 3 - Part 2.3: Optimized Concurrent Benchmark
 * Eliminates connection churn, statement re-parsing, synchronized console I/O bottlenecks,
 * and livelock retry collisions while guaranteeing every transaction commits.
 */
public class OptimizedBenchmark {

    /** Holds a persistent connection and pre-compiled statements per worker thread. */
    private static final class WorkerContext implements AutoCloseable {
        final Connection con;
        final PreparedStatement psPointRead;
        final PreparedStatement psInsert;
        final PreparedStatement psFullScan;
        final PreparedStatement psUpdate;
        final StringBuilder logBuf = new StringBuilder(1024);

        WorkerContext() throws SQLException {
            this.con = SerialBenchmark.openConnection();
            this.con.setAutoCommit(false);
            this.con.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            this.psPointRead = con.prepareStatement("SELECT data_value FROM blocking_data WHERE data_id = ?");
            this.psInsert = con.prepareStatement("INSERT INTO blocking_data VALUES (?, ?, ?)");
            this.psFullScan = con.prepareStatement("SELECT sum(data_value) FROM blocking_data");
            this.psUpdate = con.prepareStatement("UPDATE blocking_data SET data_value = ?, modified_by = ? WHERE data_id = ?");
        }

        @Override
        public void close() {
            try { psPointRead.close(); } catch (SQLException ignored) {}
            try { psInsert.close(); } catch (SQLException ignored) {}
            try { psFullScan.close(); } catch (SQLException ignored) {}
            try { psUpdate.close(); } catch (SQLException ignored) {}
            try { con.close(); } catch (SQLException ignored) {}
        }
    }

    public static void main(String[] args) throws Exception {
        BenchmarkConfig cfg = BenchmarkConfig.fromSystemProperties();

        // Replace unbuffered System.out with a 64KB buffered stream to eliminate monitor contention
        PrintStream bufferedOut = new PrintStream(
                new BufferedOutputStream(new FileOutputStream(FileDescriptor.out), 65536), false);
        System.setOut(bufferedOut);

        for (int numThreads : cfg.threadList) {
            runBenchmark(numThreads, cfg, bufferedOut);
        }
        bufferedOut.flush();
    }

    private static void runBenchmark(int numThreads, BenchmarkConfig cfg, PrintStream out) throws Exception {
        SerialBenchmark.resetDatabase();
        // Enable HOT updates via FILLFACTOR=80 to minimize MVCC dead-tuple bloat during full scans
        try (Connection setupCon = SerialBenchmark.openConnection();
             Statement st = setupCon.createStatement()) {
            st.execute("ALTER TABLE blocking_data SET (fillfactor = 80);");
        }

        AtomicInteger nextInsertId = new AtomicInteger(BenchmarkConfig.NUM_TUPLES);
        AtomicInteger txCounter = new AtomicInteger(0);
        AtomicLong committedCount = new AtomicLong(0);
        AtomicLong deadlockCount = new AtomicLong(0);
        AtomicBoolean warmupDone = new AtomicBoolean(false);
        AtomicBoolean stopFlag = new AtomicBoolean(false);

        ExecutorService pool = Executors.newFixedThreadPool(numThreads);
        List<Future<Void>> futures = new ArrayList<>(numThreads);

        for (int t = 0; t < numThreads; t++) {
            final long threadSeed = BenchmarkConfig.SEED + (t * 9973L);
            futures.add(pool.submit((Callable<Void>) () -> {
                Random rng = new Random(threadSeed);
                try (WorkerContext ctx = new WorkerContext()) {
                    while (!stopFlag.get()) {
                        int txId = txCounter.getAndIncrement();
                        executeWithRetry(txId, rng, nextInsertId, ctx, cfg.verbose, deadlockCount);
                        if (warmupDone.get() && !stopFlag.get()) {
                            committedCount.incrementAndGet();
                        }
                    }
                    if (ctx.logBuf.length() > 0) {
                        out.print(ctx.logBuf.toString());
                    }
                }
                return null;
            }));
        }

        // Warmup window
        Thread.sleep(BenchmarkConfig.WARMUP_S * 1000L);
        warmupDone.set(true);
        long startNs = System.nanoTime();

        // Measured window
        Thread.sleep(BenchmarkConfig.DURATION_S * 1000L);
        stopFlag.set(true);
        long endNs = System.nanoTime();

        for (Future<Void> f : futures) {
            f.get();
        }
        pool.shutdown();
        out.flush();

        double elapsedSec = (endNs - startNs) / 1_000_000_000.0;
        long totalCommitted = committedCount.get();
        double throughput = totalCommitted / elapsedSec;

        out.printf("%n===== OPTIMIZED EXECUTION (Threads=%d) =====%n", numThreads);
        out.printf("Duration:         %.2f s%n", elapsedSec);
        out.printf("Committed txns:   %d%n", totalCommitted);
        out.printf("Deadlocks/Retries:%d%n", deadlockCount.get());
        out.printf("Throughput:       %.2f tx/s%n", throughput);
        out.flush();
    }

    private static void executeWithRetry(
            int txId, Random rng, AtomicInteger nextInsertId,
            WorkerContext ctx, boolean verbose, AtomicLong deadlockCount) throws SQLException {

        // Generate transaction workload parameters once so retries execute the exact same transaction
        double p = rng.nextDouble();
        int maxIdSnapshot = nextInsertId.get();

        int[] readIds = null;
        int insertId = -1;
        double insertVal = 0.0;
        int[] updateIds = null;
        double[] updateVals = null;

        if (p < BenchmarkConfig.P_POINT_READ) {
            Set<Integer> unique = new HashSet<>();
            while (unique.size() < BenchmarkConfig.NUM_QUERIES_PER_TASK) {
                unique.add(rng.nextInt(maxIdSnapshot));
            }
            readIds = unique.stream().mapToInt(Integer::intValue).toArray();
        } else if (p < BenchmarkConfig.P_INSERT) {
            insertId = nextInsertId.getAndIncrement();
            insertVal = rng.nextDouble() * BenchmarkConfig.MAX_VALUE;
        } else if (p >= BenchmarkConfig.P_FULL_SCAN) {
            updateIds = new int[BenchmarkConfig.NUM_QUERIES_PER_TASK];
            updateVals = new double[BenchmarkConfig.NUM_QUERIES_PER_TASK];
            for (int q = 0; q < BenchmarkConfig.NUM_QUERIES_PER_TASK; q++) {
                updateIds[q] = rng.nextInt(maxIdSnapshot);
                updateVals[q] = rng.nextDouble() * BenchmarkConfig.MAX_VALUE;
            }
        }

        boolean committed = false;
        int attempts = 0;

        while (!committed) {
            try {
                if (p < BenchmarkConfig.P_POINT_READ) {
                    ctx.con.setReadOnly(true);
                    double sum = 0.0;
                    for (int id : readIds) {
                        ctx.psPointRead.setInt(1, id);
                        try (ResultSet rs = ctx.psPointRead.executeQuery()) {
                            if (rs.next()) sum += rs.getDouble(1);
                        }
                    }
                    ctx.con.commit();
                    if (verbose) {
                        ctx.logBuf.append("Tx ").append(txId).append(" point-read sum = ").append(sum).append('\n');
                        if (ctx.logBuf.length() >= 8192) {
                            System.out.print(ctx.logBuf.toString());
                            ctx.logBuf.setLength(0);
                        }
                    }

                } else if (p < BenchmarkConfig.P_INSERT) {
                    ctx.con.setReadOnly(false);
                    ctx.psInsert.setInt(1, insertId);
                    ctx.psInsert.setDouble(2, insertVal);
                    ctx.psInsert.setInt(3, txId);
                    ctx.psInsert.executeUpdate();
                    ctx.con.commit();

                } else if (p < BenchmarkConfig.P_FULL_SCAN) {
                    ctx.con.setReadOnly(true);
                    double sum = 0.0;
                    try (ResultSet rs = ctx.psFullScan.executeQuery()) {
                        if (rs.next()) sum = rs.getDouble(1);
                    }
                    ctx.con.commit();
                    if (verbose) {
                        ctx.logBuf.append("Tx ").append(txId).append(" full-scan sum = ").append(sum).append('\n');
                        if (ctx.logBuf.length() >= 8192) {
                            System.out.print(ctx.logBuf.toString());
                            ctx.logBuf.setLength(0);
                        }
                    }

                } else {
                    ctx.con.setReadOnly(false);
                    // Preserve exact operation order (do NOT sort updateIds, per assignment hint)
                    for (int q = 0; q < BenchmarkConfig.NUM_QUERIES_PER_TASK; q++) {
                        ctx.psUpdate.setDouble(1, updateVals[q]);
                        ctx.psUpdate.setInt(2, txId);
                        ctx.psUpdate.setInt(3, updateIds[q]);
                        ctx.psUpdate.executeUpdate();
                    }
                    ctx.con.commit();
                }

                committed = true;

            } catch (SQLException e) {
                try { ctx.con.rollback(); } catch (SQLException ignored) {}

                if ("40P01".equals(e.getSQLState())) {
                    deadlockCount.incrementAndGet();
                    attempts++;
                    int maxBackoffMs = Math.min(20, 1 << Math.min(attempts, 4));
                    try {
                        Thread.sleep(ThreadLocalRandom.current().nextInt(1, maxBackoffMs + 1));
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    }
                } else {
                    throw e;
                }
            }
        }
    }
}