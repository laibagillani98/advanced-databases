import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** One worker thread = one JDBC connection (a connection is never shared between threads). */
public class Worker implements Runnable {
    private final TxnFactory factory;
    private final Stats stats;
    private final BlockingQueue<Txn> pending;
    private final AtomicBoolean running;
    private final boolean verbose;

    private Connection con;
    private PreparedStatement psRead, psInsert, psScan, psUpdate;

    Worker(TxnFactory factory, Stats stats, BlockingQueue<Txn> pending, AtomicBoolean running, boolean verbose) {
        this.factory = factory;
        this.stats = stats;
        this.pending = pending;
        this.running = running;
        this.verbose = verbose;
    }

    private void connect() throws SQLException {
        con = ConnectionFactory.getDefaultParameterConnection(ConnectionFactory.POSTGRESQL);
        con.setAutoCommit(false);
        con.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
        psRead = con.prepareStatement("SELECT data_value FROM blocking_data WHERE data_id = ?");
        psInsert = con.prepareStatement("INSERT INTO blocking_data VALUES (?, ?, ?)");
        psScan = con.prepareStatement("SELECT sum(data_value) FROM blocking_data");
        psUpdate = con.prepareStatement("UPDATE blocking_data SET data_value = ?, modified_by = ? WHERE data_id = ?");
    }

    private void close() {
        if (con != null) {
            try { con.close(); } catch (SQLException ignored) { }
        }
    }

    @Override
    public void run() {
        try {
            connect();
            while (running.get()) {
                Txn t = pending.poll(20, TimeUnit.MILLISECONDS);
                if (t == null) continue;               // queue empty: worker is idle
                long b0 = System.nanoTime();
                try {
                    runToCommit(t);
                } finally {
                    stats.busyNanos.add(System.nanoTime() - b0);
                    // Restart: a new transaction enters the system for every one that left it.
                    if (running.get()) pending.add(factory.next());
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            close();
        }
    }

    /** Reconnects if the connection is missing or broken. Returns false if that is not possible. */
    private boolean ensureConnection() {
        try {
            if (con != null && !con.isClosed() && con.isValid(2)) return true;
        } catch (SQLException ignored) { }
        close();
        try {
            connect();
            return true;
        } catch (SQLException e) {
            con = null;
            return false;
        }
    }

    /**
     * Executes t until it commits.
     *  - deadlock (40P01) / serialization failure (40001): roll back, back off, restart (as in Homework 2),
     *    with no upper limit, because these are expected and always resolve themselves;
     *  - any other SQL error (lost connection, ...): roll back, reconnect, restart, but at most
     *    BenchmarkConfig.MAX_OTHER_RETRIES times. An error that does not go away is NOT retried forever: the
     *    transaction is then counted as "abandoned" and the run is reported as INVALID.
     */
    private void runToCommit(Txn t) {
        long start = System.nanoTime();
        int attempts = 0;
        int otherFailures = 0;
        while (true) {
            try {
                if (!ensureConnection()) throw new SQLException("cannot (re)connect to the database", "08001");
                double result = execute(t);
                con.commit();
                stats.commits[t.type.ordinal()].increment();
                stats.latNanos[t.type.ordinal()].add(System.nanoTime() - start);
                if (verbose) {
                    if (t.type == TxnType.POINT_READ) {
                        System.out.println("Txn " + t.id + " POINT_READ " + Arrays.toString(t.ids) + " sum=" + result);
                    } else if (t.type == TxnType.FULL_SCAN) {
                        System.out.println("Txn " + t.id + " FULL_SCAN sum=" + result);
                    }
                }
                return;
            } catch (SQLException e) {
                try { if (con != null) con.rollback(); } catch (SQLException ignored) { }
                String state = e.getSQLState();
                if ("40P01".equals(state) || "40001".equals(state)) {
                    if ("40P01".equals(state)) stats.deadlocks.increment();
                    stats.retries.increment();
                    attempts++;
                    try {   // random back-off so that the same transactions do not collide again
                        Thread.sleep(ThreadLocalRandom.current().nextInt(1, 5 * Math.min(attempts, 10) + 1));
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    }
                    continue;
                }
                if ("23505".equals(state) && t.type == TxnType.INSERT && otherFailures > 0) {
                    // The key of an INSERT is unique to this transaction, so a duplicate key after an earlier
                    // failed attempt means that attempt had in fact committed (the connection broke while the
                    // commit was being acknowledged). Count it as committed instead of inserting twice.
                    stats.commits[t.type.ordinal()].increment();
                    stats.latNanos[t.type.ordinal()].add(System.nanoTime() - start);
                    return;
                }
                otherFailures++;
                stats.otherFailures.increment();
                System.err.println("Txn " + t.id + " (" + t.type + ") failed, attempt " + otherFailures + " of "
                        + (BenchmarkConfig.MAX_OTHER_RETRIES + 1) + ": " + e.getMessage());
                if (otherFailures > BenchmarkConfig.MAX_OTHER_RETRIES) {
                    stats.abandoned.increment();
                    System.err.println("Txn " + t.id + " (" + t.type + ") ABANDONED after " + otherFailures
                            + " failed attempts - this run is INVALID");
                    return;
                }
                try {       // short pause before the retry (the next attempt reconnects if necessary)
                    Thread.sleep(100L * otherFailures);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    /** Runs the statements of t (no commit). Returns the printed result of read transactions. */
    private double execute(Txn t) throws SQLException {
        double sum = 0;
        switch (t.type) {
            case POINT_READ:
                for (int id : t.ids) {                       // one SQL statement per tuple
                    psRead.setInt(1, id);
                    try (ResultSet rs = psRead.executeQuery()) {
                        if (rs.next()) sum += rs.getDouble(1);
                    }
                }
                return sum;
            case INSERT:
                psInsert.setInt(1, t.newId);
                psInsert.setDouble(2, t.values[0]);
                psInsert.setInt(3, (int) t.id);
                psInsert.executeUpdate();
                return 0;
            case FULL_SCAN:
                try (ResultSet rs = psScan.executeQuery()) {
                    rs.next();
                    return rs.getDouble(1);
                }
            default: // WRITE: three single-tuple updates, in the order they were generated
                for (int i = 0; i < t.ids.length; i++) {
                    psUpdate.setDouble(1, t.values[i]);
                    psUpdate.setInt(2, (int) t.id);
                    psUpdate.setInt(3, t.ids[i]);
                    psUpdate.executeUpdate();
                }
                return 0;
        }
    }
}
