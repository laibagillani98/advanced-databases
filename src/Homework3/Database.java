import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Random;

/** Everything that touches the table outside the workers: create + load it, and count its rows. */
public final class Database {

    /** (Re)creates blocking_data with 50,000 tuples. Dropping the table also removes tuples inserted by earlier runs. */
    public static void createDB() throws SQLException {
        try (Connection con = ConnectionFactory.getDefaultParameterConnection(ConnectionFactory.POSTGRESQL)) {
            try (Statement st = con.createStatement()) {
                st.execute("DROP TABLE IF EXISTS blocking_data");
                st.execute("CREATE TABLE blocking_data ( data_id integer primary key, data_value float, modified_by integer)");
            }
            con.setAutoCommit(false);
            Random r = new Random(BenchmarkConfig.SEED);
            try (PreparedStatement ps = con.prepareStatement("INSERT INTO blocking_data VALUES (?, ?, ?)")) {
                for (int i = 0; i < BenchmarkConfig.NUM_TUPLES; i++) {
                    ps.setInt(1, i);
                    ps.setDouble(2, r.nextDouble() * BenchmarkConfig.MAX_VALUE);
                    ps.setInt(3, 0);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            con.commit();
            con.setAutoCommit(true);
            // Fresh table: set hint bits / visibility map / statistics now, so that the first full scans
            // in the benchmark do not pay for it. Not part of the measured time.
            try (Statement st = con.createStatement()) {
                st.execute("VACUUM ANALYZE blocking_data");
            }
        }
    }

    /** Number of rows currently in blocking_data (used for the final sanity check). */
    public static long countRows() throws SQLException {
        try (Connection con = ConnectionFactory.getDefaultParameterConnection(ConnectionFactory.POSTGRESQL);
             Statement st = con.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM blocking_data")) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
