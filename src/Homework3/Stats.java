import java.util.concurrent.atomic.LongAdder;

/** Thread-safe counters that the workers update while the benchmark runs. */
public final class Stats {
    final LongAdder[] commits = adders(TxnType.values().length);
    final LongAdder[] latNanos = adders(TxnType.values().length);
    final LongAdder busyNanos = new LongAdder();
    final LongAdder deadlocks = new LongAdder();
    final LongAdder retries = new LongAdder();
    final LongAdder otherFailures = new LongAdder();
    final LongAdder abandoned = new LongAdder();

    private static LongAdder[] adders(int n) {
        LongAdder[] a = new LongAdder[n];
        for (int i = 0; i < n; i++) a[i] = new LongAdder();
        return a;
    }

    Snapshot take() {
        Snapshot s = new Snapshot();
        s.t = System.nanoTime();
        for (int i = 0; i < commits.length; i++) {
            s.commits[i] = commits[i].sum();
            s.latNanos[i] = latNanos[i].sum();
        }
        s.busyNanos = busyNanos.sum();
        s.deadlocks = deadlocks.sum();
        s.retries = retries.sum();
        s.other = otherFailures.sum();
        return s;
    }
}
