/** One transaction to run: what kind it is and the data it needs. Immutable. */
public final class Txn {
    final long id;
    final TxnType type;
    final int[] ids;        // tuples to read / update
    final double[] values;  // new values for INSERT / WRITE
    final int newId;        // primary key for INSERT

    Txn(long id, TxnType type, int[] ids, double[] values, int newId) {
        this.id = id;
        this.type = type;
        this.ids = ids;
        this.values = values;
        this.newId = newId;
    }
}
