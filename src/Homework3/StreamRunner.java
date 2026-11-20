import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Runs ONE benchmark: load the table, keep a constant backlog of transactions in a FIFO queue,
 * let the worker threads drain it (every commit puts a new transaction in), measure a window.
 */
public final class StreamRunner {

    public static BenchmarkResult run(int threads, int backlog, boolean verbose, boolean ticks) throws Exception {
        System.out.println("\n>>> Loading " + BenchmarkConfig.NUM_TUPLES + " tuples ...");
        Database.createDB();

        TxnFactory factory = new TxnFactory();
        Stats stats = new Stats();
        BlockingQueue<Txn> pending = new LinkedBlockingQueue<>();
        AtomicBoolean running = new AtomicBoolean(true);
        for (int i = 0; i < backlog; i++) pending.add(factory.next());   // initial population

        Thread[] workers = startWorkers(threads, factory, stats, pending, running, verbose, backlog);
        Snapshot[] window = measure(stats, pending, ticks);             // [start, end] of the measurement window

        running.set(false);                       // workers finish their current transaction and stop
        for (Thread w : workers) w.join();
        Snapshot fin = stats.take();              // final counters, after every worker has finished

        return buildResult(threads, backlog, window[0], window[1], fin, stats);
    }

    private static Thread[] startWorkers(int threads, TxnFactory factory, Stats stats, BlockingQueue<Txn> pending,
                                         AtomicBoolean running, boolean verbose, int backlog) {
        Thread[] workers = new Thread[threads];
        for (int i = 0; i < threads; i++) {
            workers[i] = new Thread(new Worker(factory, stats, pending, running, verbose), "worker-" + i);
        }
        System.out.println(">>> Streaming: threads=" + threads + " backlog=" + backlog
                + " warmup=" + BenchmarkConfig.WARMUP_S + "s window=" + BenchmarkConfig.DURATION_S + "s");
        for (Thread w : workers) w.start();
        return workers;
    }

    /** Waits warm-up + window, one tick per second; returns the snapshots at the start and the end of the window. */
    private static Snapshot[] measure(Stats stats, BlockingQueue<Txn> pending, boolean ticks) throws InterruptedException {
        int warmup = BenchmarkConfig.WARMUP_S;
        long t0 = System.nanoTime();
        Snapshot prev = stats.take();
        Snapshot winStart = (warmup == 0) ? prev : null;
        for (int s = 1; s <= warmup + BenchmarkConfig.DURATION_S; s++) {
            long wait = t0 + s * 1_000_000_000L - System.nanoTime();
            if (wait > 0) Thread.sleep(wait / 1_000_000, (int) (wait % 1_000_000));
            Snapshot cur = stats.take();
            if (ticks) Report.printTick(s, s <= warmup, cur, prev, pending.size());
            if (s == warmup) winStart = cur;
            prev = cur;
        }
        return new Snapshot[]{winStart, prev};
    }

    private static BenchmarkResult buildResult(int threads, int backlog, Snapshot winStart, Snapshot winEnd,
                                               Snapshot fin, Stats stats) throws Exception {
        Snapshot win = winEnd.minus(winStart);
        BenchmarkResult r = new BenchmarkResult();
        r.threads = threads;
        r.backlog = backlog;
        r.seconds = win.t / 1e9;
        r.commits = win.totalCommits();
        r.tps = r.commits / r.seconds;
        r.perType = win.commits;
        r.avgLatMs = new double[win.commits.length];
        for (int i = 0; i < r.avgLatMs.length; i++) {
            r.avgLatMs[i] = win.commits[i] == 0 ? 0 : win.latNanos[i] / (double) win.commits[i] / 1e6;
        }
        r.utilization = win.busyNanos / (threads * (double) win.t);
        r.deadlocks = fin.deadlocks;
        r.retries = fin.retries;
        r.other = fin.other;
        r.abandoned = stats.abandoned.sum();
        // sanity check: every committed INSERT must be in the table
        r.rows = Database.countRows();
        r.expectedRows = BenchmarkConfig.NUM_TUPLES + fin.commits[TxnType.INSERT.ordinal()];
        return r;
    }
}
