import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashSet;
import java.util.Properties;
import java.util.Random;
import java.util.Set;

/**
 * Homework 3 - Part 2.1: Serial Execution Baseline
 * Executes the exact workload mix from Part 1 sequentially on 1 thread
 * using a single persistent connection (zero deadlocks, zero lock contention).
 */
public class SerialBenchmark {

    static Connection openConnection() throws SQLException {
        String pw = System.getenv("DB_PASSWORD");
        if (pw == null || pw.isEmpty()) {
            throw new IllegalStateException("DB_PASSWORD environment variable is missing");
        }
        Properties props = new Properties();
        props.setProperty("user", "postgres");
        props.setProperty("password", pw);
        props.setProperty("ssl", "false");
        return DriverManager.getConnection("jdbc:postgresql://localhost:5432/homework2", props);
    }

    public static void main(String[] args) throws Exception {
        BenchmarkConfig cfg = BenchmarkConfig.fromSystemProperties();
        resetDatabase();

        Random rng = new Random(BenchmarkConfig.SEED);
        int nextInsertId = BenchmarkConfig.NUM_TUPLES;

        try (Connection con = openConnection();
             PreparedStatement psPointRead = con.prepareStatement("SELECT data_value FROM blocking_data WHERE data_id = ?");
             PreparedStatement psInsert = con.prepareStatement("INSERT INTO blocking_data VALUES (?, ?, ?)");
             PreparedStatement psFullScan = con.prepareStatement("SELECT sum(data_value) FROM blocking_data");
             PreparedStatement psUpdate = con.prepareStatement("UPDATE blocking_data SET data_value = ?, modified_by = ? WHERE data_id = ?")) {

            con.setAutoCommit(false);
            con.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);

            // 1. Warmup phase (not measured)
            long warmupEnd = System.nanoTime() + BenchmarkConfig.WARMUP_S * 1_000_000_000L;
            int txId = 0;
            while (System.nanoTime() < warmupEnd) {
                nextInsertId = executeSingleTransaction(
                        txId++, rng, nextInsertId, con,
                        psPointRead, psInsert, psFullScan, psUpdate, false
                );
            }

            // 2. Measured benchmark phase
            long committed = 0;
            long startNs = System.nanoTime();
            long endNs = startNs + BenchmarkConfig.DURATION_S * 1_000_000_000L;

            while (System.nanoTime() < endNs) {
                nextInsertId = executeSingleTransaction(
                        txId++, rng, nextInsertId, con,
                        psPointRead, psInsert, psFullScan, psUpdate, cfg.verbose
                );
                committed++;
            }

            double elapsedSec = (System.nanoTime() - startNs) / 1_000_000_000.0;
            double throughput = committed / elapsedSec;

            System.out.println("\n===== SERIAL EXECUTION SUMMARY =====");
            System.out.printf("Duration:         %.2f s%n", elapsedSec);
            System.out.printf("Committed txns:   %d%n", committed);
            System.out.printf("Throughput:       %.2f tx/s%n", throughput);
        }
    }

    private static int executeSingleTransaction(
            int txId, Random rng, int nextInsertId, Connection con,
            PreparedStatement psPointRead, PreparedStatement psInsert,
            PreparedStatement psFullScan, PreparedStatement psUpdate, boolean verbose) throws SQLException {

        double p = rng.nextDouble();

        if (p < BenchmarkConfig.P_POINT_READ) {
            // 1b. Read-only multi-point query (3 distinct random tuples)
            con.setReadOnly(true);
            Set<Integer> ids = new HashSet<>();
            while (ids.size() < BenchmarkConfig.NUM_QUERIES_PER_TASK) {
                ids.add(rng.nextInt(nextInsertId));
            }
            double sum = 0.0;
            for (int id : ids) {
                psPointRead.setInt(1, id);
                try (ResultSet rs = psPointRead.executeQuery()) {
                    if (rs.next()) sum += rs.getDouble(1);
                }
            }
            con.commit();
            if (verbose) System.out.println("Tx " + txId + " point-read sum = " + sum);

        } else if (p < BenchmarkConfig.P_INSERT) {
            // 1c. Insert 1 new tuple
            con.setReadOnly(false);
            psInsert.setInt(1, nextInsertId);
            psInsert.setDouble(2, rng.nextDouble() * BenchmarkConfig.MAX_VALUE);
            psInsert.setInt(3, txId);
            psInsert.executeUpdate();
            con.commit();
            nextInsertId++;

        } else if (p < BenchmarkConfig.P_FULL_SCAN) {
            // 1d. Full table read-only scan
            con.setReadOnly(true);
            double sum = 0.0;
            try (ResultSet rs = psFullScan.executeQuery()) {
                if (rs.next()) sum = rs.getDouble(1);
            }
            con.commit();
            if (verbose) System.out.println("Tx " + txId + " full-scan sum = " + sum);

        } else {
            // 1e. Write query (3 single-tuple updates, preserving operation order)
            con.setReadOnly(false);
            for (int q = 0; q < BenchmarkConfig.NUM_QUERIES_PER_TASK; q++) {
                int targetId = rng.nextInt(nextInsertId);
                psUpdate.setDouble(1, rng.nextDouble() * BenchmarkConfig.MAX_VALUE);
                psUpdate.setInt(2, txId);
                psUpdate.setInt(3, targetId);
                psUpdate.executeUpdate();
            }
            con.commit();
        }
        return nextInsertId;
    }

    static void resetDatabase() throws SQLException {
        Random initRng = new Random(BenchmarkConfig.SEED);
        try (Connection con = openConnection();
             Statement st = con.createStatement()) {
            st.execute("DROP TABLE IF EXISTS blocking_data;");
            st.execute("CREATE TABLE blocking_data (data_id integer primary key, data_value float, modified_by integer);");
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
        }
    }
}