// import java.io.BufferedOutputStream;
// import java.io.FileDescriptor;
// import java.io.FileOutputStream;
// import java.io.PrintStream;
// import java.sql.Connection;
// import java.sql.PreparedStatement;
// import java.sql.ResultSet;
// import java.sql.SQLException;
// import java.sql.Statement;
// import java.util.ArrayList;
// import java.util.HashSet;
// import java.util.List;
// import java.util.Random;
// import java.util.Set;
// import java.util.concurrent.Callable;
// import java.util.concurrent.ExecutorService;
// import java.util.concurrent.Executors;
// import java.util.concurrent.Future;
// import java.util.concurrent.ThreadLocalRandom;
// import java.util.concurrent.atomic.AtomicBoolean;
// import java.util.concurrent.atomic.AtomicInteger;
// import java.util.concurrent.atomic.AtomicLong;

// /**
//  * Homework 3 - Part 2.3: Optimized Concurrent Benchmark
//  * Eliminates connection churn, statement re-parsing, extra setReadOnly() round-trips,
//  * unnecessary single-statement commits, synchronized console I/O bottlenecks,
//  * and livelock retry collisions while guaranteeing every transaction commits.
//  */
// public class OptimizedBenchmark {

//     /** Holds a persistent connection and pre-compiled statements per worker thread. */
//     private static final class WorkerContext implements AutoCloseable {
//         final Connection con;
//         final PreparedStatement psPointRead;
//         final PreparedStatement psInsert;
//         final PreparedStatement psFullScan;
//         final PreparedStatement psUpdate;
//         final StringBuilder logBuf = new StringBuilder(1024);
//         boolean autoCommitState = false;

//         WorkerContext() throws SQLException {
//             this.con = SerialBenchmark.openConnection();
//             this.con.setAutoCommit(false);
//             this.con.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
//             this.psPointRead = con.prepareStatement("SELECT data_value FROM blocking_data WHERE data_id = ?");
//             this.psInsert = con.prepareStatement("INSERT INTO blocking_data VALUES (?, ?, ?)");
//             this.psFullScan = con.prepareStatement("SELECT sum(data_value) FROM blocking_data");
//             this.psUpdate = con.prepareStatement("UPDATE blocking_data SET data_value = ?, modified_by = ? WHERE data_id = ?");
//         }

//         void ensureAutoCommit(boolean desired) throws SQLException {
//             if (autoCommitState != desired) {
//                 con.setAutoCommit(desired);
//                 autoCommitState = desired;
//             }
//         }

//         @Override
//         public void close() {
//             try { psPointRead.close(); } catch (SQLException ignored) {}
//             try { psInsert.close(); } catch (SQLException ignored) {}
//             try { psFullScan.close(); } catch (SQLException ignored) {}
//             try { psUpdate.close(); } catch (SQLException ignored) {}
//             try { con.close(); } catch (SQLException ignored) {}
//         }
//     }

//     public static void main(String[] args) throws Exception {
//         BenchmarkConfig cfg = BenchmarkConfig.fromSystemProperties();

//         // Replace unbuffered System.out with a 64KB buffered stream to eliminate monitor contention
//         PrintStream bufferedOut = new PrintStream(
//                 new BufferedOutputStream(new FileOutputStream(FileDescriptor.out), 65536), false);
//         System.setOut(bufferedOut);

//         for (int numThreads : cfg.threadList) {
//             runBenchmark(numThreads, cfg, bufferedOut);
//         }
//         bufferedOut.flush();
//     }

//     private static void runBenchmark(int numThreads, BenchmarkConfig cfg, PrintStream out) throws Exception {
//         SerialBenchmark.resetDatabase();
//         // Enable HOT updates via FILLFACTOR=80 to minimize MVCC dead-tuple bloat during full scans
//         try (Connection setupCon = SerialBenchmark.openConnection();
//              Statement st = setupCon.createStatement()) {
//             st.execute("ALTER TABLE blocking_data SET (fillfactor = 80);");
//         }

//         AtomicInteger nextInsertId = new AtomicInteger(BenchmarkConfig.NUM_TUPLES);
//         AtomicInteger txCounter = new AtomicInteger(0);
//         AtomicLong committedCount = new AtomicLong(0);
//         AtomicLong deadlockCount = new AtomicLong(0);
//         AtomicBoolean warmupDone = new AtomicBoolean(false);
//         AtomicBoolean stopFlag = new AtomicBoolean(false);

//         ExecutorService pool = Executors.newFixedThreadPool(numThreads);
//         List<Future<Void>> futures = new ArrayList<>(numThreads);

//         for (int t = 0; t < numThreads; t++) {
//             final long threadSeed = BenchmarkConfig.SEED + (t * 9973L);
//             futures.add(pool.submit((Callable<Void>) () -> {
//                 Random rng = new Random(threadSeed);
//                 try (WorkerContext ctx = new WorkerContext()) {
//                     while (!stopFlag.get()) {
//                         int txId = txCounter.getAndIncrement();
//                         executeWithRetry(txId, rng, nextInsertId, ctx, cfg.verbose, deadlockCount);
//                         if (warmupDone.get() && !stopFlag.get()) {
//                             committedCount.incrementAndGet();
//                         }
//                     }
//                     if (ctx.logBuf.length() > 0) {
//                         out.print(ctx.logBuf.toString());
//                     }
//                 }
//                 return null;
//             }));
//         }

//         // Warmup window
//         Thread.sleep(BenchmarkConfig.WARMUP_S * 1000L);
//         warmupDone.set(true);
//         long startNs = System.nanoTime();

//         // Measured window
//         Thread.sleep(BenchmarkConfig.DURATION_S * 1000L);
//         stopFlag.set(true);
//         long endNs = System.nanoTime();

//         for (Future<Void> f : futures) {
//             f.get();
//         }
//         pool.shutdown();
//         out.flush();

//         double elapsedSec = (endNs - startNs) / 1_000_000_000.0;
//         long totalCommitted = committedCount.get();
//         double throughput = totalCommitted / elapsedSec;

//         out.printf("%n===== OPTIMIZED EXECUTION (Threads=%d) =====%n", numThreads);
//         out.printf("Duration:         %.2f s%n", elapsedSec);
//         out.printf("Committed txns:   %d%n", totalCommitted);
//         out.printf("Deadlocks/Retries:%d%n", deadlockCount.get());
//         out.printf("Throughput:       %.2f tx/s%n", throughput);
//         out.flush();
//     }

//     private static void executeWithRetry(
//             int txId, Random rng, AtomicInteger nextInsertId,
//             WorkerContext ctx, boolean verbose, AtomicLong deadlockCount) throws SQLException {

//         // Generate transaction workload parameters once so retries execute the exact same transaction
//         double p = rng.nextDouble();
//         int maxIdSnapshot = nextInsertId.get();

//         int[] readIds = null;
//         int insertId = -1;
//         double insertVal = 0.0;
//         int[] updateIds = null;
//         double[] updateVals = null;

//         if (p < BenchmarkConfig.P_POINT_READ) {
//             Set<Integer> unique = new HashSet<>();
//             while (unique.size() < BenchmarkConfig.NUM_QUERIES_PER_TASK) {
//                 unique.add(rng.nextInt(maxIdSnapshot));
//             }
//             readIds = unique.stream().mapToInt(Integer::intValue).toArray();
//         } else if (p < BenchmarkConfig.P_INSERT) {
//             insertId = nextInsertId.getAndIncrement();
//             insertVal = rng.nextDouble() * BenchmarkConfig.MAX_VALUE;
//         } else if (p >= BenchmarkConfig.P_FULL_SCAN) {
//             updateIds = new int[BenchmarkConfig.NUM_QUERIES_PER_TASK];
//             updateVals = new double[BenchmarkConfig.NUM_QUERIES_PER_TASK];
//             for (int q = 0; q < BenchmarkConfig.NUM_QUERIES_PER_TASK; q++) {
//                 updateIds[q] = rng.nextInt(maxIdSnapshot);
//                 updateVals[q] = rng.nextDouble() * BenchmarkConfig.MAX_VALUE;
//             }
//         }

//         boolean committed = false;
//         int attempts = 0;

//         while (!committed) {
//             try {
//                 if (p < BenchmarkConfig.P_POINT_READ) {
//                     // Multi-statement read transaction (3 queries in one atomic snapshot)
//                     ctx.ensureAutoCommit(false);
//                     double sum = 0.0;
//                     for (int id : readIds) {
//                         ctx.psPointRead.setInt(1, id);
//                         try (ResultSet rs = ctx.psPointRead.executeQuery()) {
//                             if (rs.next()) sum += rs.getDouble(1);
//                         }
//                     }
//                     ctx.con.commit();
//                     if (verbose) {
//                         ctx.logBuf.append("Tx ").append(txId).append(" point-read sum = ").append(sum).append('\n');
//                         if (ctx.logBuf.length() >= 8192) {
//                             System.out.print(ctx.logBuf.toString());
//                             ctx.logBuf.setLength(0);
//                         }
//                     }

//                 } else if (p < BenchmarkConfig.P_INSERT) {
//                     // Single-statement insert: autoCommit=true avoids an extra COMMIT network round-trip
//                     ctx.ensureAutoCommit(true);
//                     ctx.psInsert.setInt(1, insertId);
//                     ctx.psInsert.setDouble(2, insertVal);
//                     ctx.psInsert.setInt(3, txId);
//                     ctx.psInsert.executeUpdate();

//                 } else if (p < BenchmarkConfig.P_FULL_SCAN) {
//                     // Single-statement full scan: autoCommit=true avoids an extra COMMIT network round-trip
//                     ctx.ensureAutoCommit(true);
//                     double sum = 0.0;
//                     try (ResultSet rs = ctx.psFullScan.executeQuery()) {
//                         if (rs.next()) sum = rs.getDouble(1);
//                     }
//                     if (verbose) {
//                         ctx.logBuf.append("Tx ").append(txId).append(" full-scan sum = ").append(sum).append('\n');
//                         if (ctx.logBuf.length() >= 8192) {
//                             System.out.print(ctx.logBuf.toString());
//                             ctx.logBuf.setLength(0);
//                         }
//                     }

//                 } else {
//                     // Multi-statement write transaction (3 updates in exact operation order)
//                     ctx.ensureAutoCommit(false);
//                     for (int q = 0; q < BenchmarkConfig.NUM_QUERIES_PER_TASK; q++) {
//                         ctx.psUpdate.setDouble(1, updateVals[q]);
//                         ctx.psUpdate.setInt(2, txId);
//                         ctx.psUpdate.setInt(3, updateIds[q]);
//                         ctx.psUpdate.executeUpdate();
//                     }
//                     ctx.con.commit();
//                 }

//                 committed = true;

//             } catch (SQLException e) {
//                 if (!ctx.autoCommitState) {
//                     try { ctx.con.rollback(); } catch (SQLException ignored) {}
//                 }

//                 if ("40P01".equals(e.getSQLState())) {
//                     deadlockCount.incrementAndGet();
//                     attempts++;
//                     int maxBackoffMs = Math.min(20, 1 << Math.min(attempts, 4));
//                     try {
//                         Thread.sleep(ThreadLocalRandom.current().nextInt(1, maxBackoffMs + 1));
//                     } catch (InterruptedException ie) {
//                         Thread.currentThread().interrupt();
//                     }
//                 } else {
//                     throw e;
//                 }
//             }
//         }
//     }
// }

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
import java.util.List;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Homework 3 - Part 2.3: Optimized Concurrent Benchmark (corrected version).
 *
 * What changed compared to the previous version (and why it is faster):
 *  1. FILLFACTOR is now applied when the table is CREATED. Before, ALTER TABLE ... SET (fillfactor)
 *     ran after the data was loaded, so every existing page was already 100% full and no UPDATE could
 *     be a HOT update. Dead tuples piled up and every full scan (about 64% of worker time) had to
 *     wade through them. Now HOT updates + page pruning keep the table at constant size.
 *  2. VACUUM (ANALYZE) after loading: hint bits / visibility map are set, so the first scans are cheap.
 *  3. Per-table autovacuum is made more aggressive so leftover dead tuples are cleaned up early.
 *  4. The 3 UPDATEs of a WRITE transaction go out as ONE JDBC batch (same order, same statements):
 *     4 network round trips become 2 (batch + commit).
 *  5. synchronous_commit = off (optional, -Dasynccommit=false to disable): INSERT/WRITE commits no
 *     longer wait for the WAL flush to disk. Transactions still commit; only crash durability of the
 *     last few milliseconds is relaxed. Mention this in the talk.
 *  6. jit = off per session (avoids accidental JIT compile cost on the SUM scan).
 *  7. All connections are opened BEFORE the clock starts (a start gate), so connection set-up is
 *     never part of the warm-up/measurement window.
 *  8. Row ids are drawn only from rows that really exist (0..NUM_TUPLES-1). Before, ids of inserts
 *     that were allocated but not yet committed could be read/updated (0 rows hit = wasted work).
 *  9. Deadlock detection looks at the whole exception chain (BatchUpdateException hides the
 *     SQLSTATE in getNextException()/getCause()), so a deadlock inside a batch is still retried.
 * 10. Less client overhead: no HashSet/boxing per transaction, per-thread counters instead of a
 *     shared AtomicLong, buffered console output (flushed in 8 KB chunks).
 *
 * Extra options (all -D): fillfactor (default 80), asynccommit (default true).
 */
public class OptimizedBenchmark {

    private static final int FILLFACTOR = Integer.getInteger("fillfactor", 80);
    private static final boolean ASYNC_COMMIT =
            Boolean.parseBoolean(System.getProperty("asynccommit", "true"));

    /** One persistent connection + pre-compiled statements per worker thread. */
    private static final class WorkerContext implements AutoCloseable {
        final Connection con;
        final PreparedStatement psPointRead;
        final PreparedStatement psInsert;
        final PreparedStatement psFullScan;
        final PreparedStatement psUpdate;
        final StringBuilder logBuf = new StringBuilder(16384);
        boolean autoCommitState;

        WorkerContext() throws SQLException {
            this.con = SerialBenchmark.openConnection();
            try {
                this.con.setAutoCommit(true);
                try (Statement st = con.createStatement()) {
                    st.execute("SET jit = off");
                    if (ASYNC_COMMIT) st.execute("SET synchronous_commit = off");
                }
                this.con.setAutoCommit(false);
                this.autoCommitState = false;
                this.con.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
                this.psPointRead = con.prepareStatement("SELECT data_value FROM blocking_data WHERE data_id = ?");
                this.psInsert = con.prepareStatement("INSERT INTO blocking_data VALUES (?, ?, ?)");
                this.psFullScan = con.prepareStatement("SELECT sum(data_value) FROM blocking_data");
                this.psUpdate = con.prepareStatement("UPDATE blocking_data SET data_value = ?, modified_by = ? WHERE data_id = ?");
            } catch (SQLException | RuntimeException e) {
                try { con.close(); } catch (SQLException ignored) {}
                throw e;
            }
        }

        void ensureAutoCommit(boolean desired) throws SQLException {
            if (autoCommitState != desired) {
                con.setAutoCommit(desired);
                autoCommitState = desired;
            }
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

        // Buffered stdout: workers no longer fight over an unbuffered, synchronized console.
        PrintStream bufferedOut = new PrintStream(
                new BufferedOutputStream(new FileOutputStream(FileDescriptor.out), 65536), false);
        System.setOut(bufferedOut);

        bufferedOut.printf("Optimized run: fillfactor=%d, synchronous_commit=%s%n",
                FILLFACTOR, ASYNC_COMMIT ? "off" : "on");
        for (int numThreads : cfg.threadList) {
            runBenchmark(numThreads, cfg, bufferedOut);
        }
        bufferedOut.flush();
    }

    /** Creates + loads the table with the target fillfactor from the very beginning (not timed). */
    private static void prepareTable() throws SQLException {
        Random initRng = new Random(BenchmarkConfig.SEED);
        try (Connection con = SerialBenchmark.openConnection()) {
            con.setAutoCommit(true);
            try (Statement st = con.createStatement()) {
                st.execute("DROP TABLE IF EXISTS blocking_data");
                st.execute("CREATE TABLE blocking_data (data_id integer primary key, "
                        + "data_value float, modified_by integer) "
                        + "WITH (fillfactor = " + FILLFACTOR + ", "
                        + "autovacuum_vacuum_scale_factor = 0.02, "
                        + "autovacuum_vacuum_threshold = 500, "
                        + "autovacuum_analyze_scale_factor = 0.05)");
            }
            con.setAutoCommit(false);
            try (PreparedStatement ps = con.prepareStatement("INSERT INTO blocking_data VALUES (?, ?, ?)")) {
                for (int i = 0; i < BenchmarkConfig.NUM_TUPLES; i++) {
                    ps.setInt(1, i);
                    ps.setDouble(2, initRng.nextDouble() * BenchmarkConfig.MAX_VALUE);
                    ps.setInt(3, 0);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            con.commit();
            con.setAutoCommit(true);   // VACUUM cannot run inside a transaction block
            try (Statement st = con.createStatement()) {
                st.execute("VACUUM (ANALYZE) blocking_data");
            }
        }
    }

    private static void runBenchmark(int numThreads, BenchmarkConfig cfg, PrintStream out) throws Exception {
        prepareTable();

        AtomicInteger nextInsertId = new AtomicInteger(BenchmarkConfig.NUM_TUPLES);
        AtomicInteger txCounter = new AtomicInteger(0);
        AtomicLong deadlockCount = new AtomicLong(0);
        AtomicBoolean measuring = new AtomicBoolean(false);
        AtomicBoolean stopFlag = new AtomicBoolean(false);
        long[] committedPerThread = new long[numThreads];

        // Open every connection BEFORE the clock starts.
        List<WorkerContext> contexts = new ArrayList<>(numThreads);
        try {
            for (int t = 0; t < numThreads; t++) contexts.add(new WorkerContext());
        } catch (SQLException | RuntimeException e) {
            for (WorkerContext c : contexts) c.close();
            throw e;
        }

        ExecutorService pool = Executors.newFixedThreadPool(numThreads);
        List<Future<Void>> futures = new ArrayList<>(numThreads);
        CountDownLatch go = new CountDownLatch(1);

        for (int t = 0; t < numThreads; t++) {
            final int idx = t;
            final WorkerContext ctx = contexts.get(t);
            final long threadSeed = BenchmarkConfig.SEED + (t * 9973L);
            futures.add(pool.submit((Callable<Void>) () -> {
                Random rng = new Random(threadSeed);
                try (WorkerContext c = ctx) {
                    go.await();
                    long committed = 0;
                    while (!stopFlag.get()) {
                        int txId = txCounter.getAndIncrement();
                        executeWithRetry(txId, rng, nextInsertId, c, cfg.verbose, deadlockCount, out);
                        if (measuring.get() && !stopFlag.get()) committed++;
                    }
                    committedPerThread[idx] = committed;
                    if (c.logBuf.length() > 0) out.print(c.logBuf);
                }
                return null;
            }));
        }

        go.countDown();
        Thread.sleep(BenchmarkConfig.WARMUP_S * 1000L);
        measuring.set(true);
        long startNs = System.nanoTime();

        Thread.sleep(BenchmarkConfig.DURATION_S * 1000L);
        stopFlag.set(true);
        long endNs = System.nanoTime();

        for (Future<Void> f : futures) f.get();
        pool.shutdown();
        out.flush();

        long totalCommitted = 0;
        for (long c : committedPerThread) totalCommitted += c;
        double elapsedSec = (endNs - startNs) / 1_000_000_000.0;
        double throughput = totalCommitted / elapsedSec;

        out.printf("%n===== OPTIMIZED EXECUTION (Threads=%d) =====%n", numThreads);
        out.printf("Duration:         %.2f s%n", elapsedSec);
        out.printf("Committed txns:   %d%n", totalCommitted);
        out.printf("Deadlocks/Retries:%d%n", deadlockCount.get());
        out.printf("Throughput:       %.2f tx/s%n", throughput);
        out.flush();
    }

    /** k distinct random ids in [0, bound), no boxing. */
    private static int[] distinctIds(Random rng, int bound, int k) {
        int[] ids = new int[k];
        int n = 0;
        while (n < k) {
            int cand = rng.nextInt(bound);
            boolean dup = false;
            for (int i = 0; i < n; i++) if (ids[i] == cand) { dup = true; break; }
            if (!dup) ids[n++] = cand;
        }
        return ids;
    }

    private static boolean isDeadlock(SQLException e) {
        Throwable t = e;
        for (int depth = 0; t != null && depth < 10; depth++, t = t.getCause()) {
            if (t instanceof SQLException) {
                for (SQLException n = (SQLException) t; n != null; n = n.getNextException()) {
                    if ("40P01".equals(n.getSQLState())) return true;
                }
            }
        }
        return false;
    }

    private static void log(WorkerContext ctx, PrintStream out, String line) {
        ctx.logBuf.append(line).append('\n');
        if (ctx.logBuf.length() >= 8192) {
            out.print(ctx.logBuf);
            ctx.logBuf.setLength(0);
        }
    }

    private static void executeWithRetry(
            int txId, Random rng, AtomicInteger nextInsertId,
            WorkerContext ctx, boolean verbose, AtomicLong deadlockCount, PrintStream out) throws SQLException {

        // Draw all random parameters once, so a retry runs exactly the same transaction.
        final double p = rng.nextDouble();
        final int k = BenchmarkConfig.NUM_QUERIES_PER_TASK;

        int[] readIds = null;
        int insertId = -1;
        double insertVal = 0.0;
        int[] updateIds = null;
        double[] updateVals = null;

        if (p < BenchmarkConfig.P_POINT_READ) {
            readIds = distinctIds(rng, BenchmarkConfig.NUM_TUPLES, k);
        } else if (p < BenchmarkConfig.P_INSERT) {
            insertId = nextInsertId.getAndIncrement();
            insertVal = rng.nextDouble() * BenchmarkConfig.MAX_VALUE;
        } else if (p >= BenchmarkConfig.P_FULL_SCAN) {
            updateIds = distinctIds(rng, BenchmarkConfig.NUM_TUPLES, k);
            updateVals = new double[k];
            for (int q = 0; q < k; q++) updateVals[q] = rng.nextDouble() * BenchmarkConfig.MAX_VALUE;
        }

        int attempts = 0;
        while (true) {
            try {
                if (p < BenchmarkConfig.P_POINT_READ) {
                    // 3 SELECTs in one transaction (one snapshot), one COMMIT.
                    ctx.ensureAutoCommit(false);
                    double sum = 0.0;
                    for (int id : readIds) {
                        ctx.psPointRead.setInt(1, id);
                        try (ResultSet rs = ctx.psPointRead.executeQuery()) {
                            if (rs.next()) sum += rs.getDouble(1);
                        }
                    }
                    ctx.con.commit();
                    if (verbose) log(ctx, out, "Tx " + txId + " point-read sum = " + sum);

                } else if (p < BenchmarkConfig.P_INSERT) {
                    // Single statement: autocommit saves the extra COMMIT round trip.
                    ctx.ensureAutoCommit(true);
                    ctx.psInsert.setInt(1, insertId);
                    ctx.psInsert.setDouble(2, insertVal);
                    ctx.psInsert.setInt(3, txId);
                    ctx.psInsert.executeUpdate();

                } else if (p < BenchmarkConfig.P_FULL_SCAN) {
                    // Single statement: autocommit saves the extra COMMIT round trip.
                    ctx.ensureAutoCommit(true);
                    double sum = 0.0;
                    try (ResultSet rs = ctx.psFullScan.executeQuery()) {
                        if (rs.next()) sum = rs.getDouble(1);
                    }
                    if (verbose) log(ctx, out, "Tx " + txId + " full-scan sum = " + sum);

                } else {
                    // 3 single-row UPDATEs in the original order, sent as ONE batch, then COMMIT.
                    ctx.ensureAutoCommit(false);
                    for (int q = 0; q < k; q++) {
                        ctx.psUpdate.setDouble(1, updateVals[q]);
                        ctx.psUpdate.setInt(2, txId);
                        ctx.psUpdate.setInt(3, updateIds[q]);
                        ctx.psUpdate.addBatch();
                    }
                    ctx.psUpdate.executeBatch();
                    ctx.con.commit();
                }
                return;   // committed

            } catch (SQLException e) {
                if (!ctx.autoCommitState) {
                    try { ctx.con.rollback(); } catch (SQLException ignored) {}
                }
                if (isDeadlock(e)) {
                    deadlockCount.incrementAndGet();
                    attempts++;
                    int maxBackoffMs = Math.min(20, 1 << Math.min(attempts, 4));
                    try {
                        Thread.sleep(ThreadLocalRandom.current().nextInt(1, maxBackoffMs + 1));
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw e;
                    }
                } else {
                    throw e;
                }
            }
        }
    }
}