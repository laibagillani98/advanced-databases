import java.util.Random;

/** Creates the transactions of the workload. The dice (p) are i.i.d. because one Random is used for all of them. */
public final class TxnFactory {
    private final Random rand = new Random(BenchmarkConfig.SEED);
    private int nextInsertId = BenchmarkConfig.NUM_TUPLES;   // inserted tuples get keys NUM_TUPLES, NUM_TUPLES+1, ...
    private long nextTxnId = 1;

    public synchronized Txn next() {
        long id = nextTxnId++;
        double p = rand.nextDouble();
        int n = BenchmarkConfig.NUM_QUERIES_PER_TASK;
        if (p < BenchmarkConfig.P_POINT_READ) {
            return new Txn(id, TxnType.POINT_READ, distinctIds(n), null, -1);
        } else if (p < BenchmarkConfig.P_INSERT) {
            return new Txn(id, TxnType.INSERT, null, new double[]{randomValue()}, nextInsertId++);
        } else if (p < BenchmarkConfig.P_FULL_SCAN) {
            return new Txn(id, TxnType.FULL_SCAN, null, null, -1);
        } else {
            double[] v = new double[n];
            for (int i = 0; i < v.length; i++) v[i] = randomValue();
            return new Txn(id, TxnType.WRITE, distinctIds(n), v, -1);
        }
    }

    private double randomValue() {
        return rand.nextDouble() * BenchmarkConfig.MAX_VALUE;
    }

    /** n distinct ids from the original tuples; the order is random and kept (no canonical lock order). */
    private int[] distinctIds(int n) {
        int[] ids = new int[n];
        for (int i = 0; i < n; i++) {
            int c;
            boolean dup;
            do {                                   // draw again until the id is new
                c = rand.nextInt(BenchmarkConfig.NUM_TUPLES);
                dup = false;
                for (int j = 0; j < i; j++) if (ids[j] == c) dup = true;
            } while (dup);
            ids[i] = c;
        }
        return ids;
    }
}
