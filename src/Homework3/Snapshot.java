/** The counters of {@link Stats} at one moment; two snapshots can be subtracted to get one time window. */
public final class Snapshot {
    long t;                                                       // System.nanoTime(), or a duration after minus()
    final long[] commits = new long[TxnType.values().length];
    final long[] latNanos = new long[TxnType.values().length];
    long busyNanos, deadlocks, retries, other;

    long totalCommits() {
        long s = 0;
        for (long c : commits) s += c;
        return s;
    }

    Snapshot minus(Snapshot o) {
        Snapshot d = new Snapshot();
        d.t = t - o.t;
        for (int i = 0; i < commits.length; i++) {
            d.commits[i] = commits[i] - o.commits[i];
            d.latNanos[i] = latNanos[i] - o.latNanos[i];
        }
        d.busyNanos = busyNanos - o.busyNanos;
        d.deadlocks = deadlocks - o.deadlocks;
        d.retries = retries - o.retries;
        d.other = other - o.other;
        return d;
    }
}
