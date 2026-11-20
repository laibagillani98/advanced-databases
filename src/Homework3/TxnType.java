/** The four kinds of transaction in the mixed workload (task 1.1). */
public enum TxnType {
    POINT_READ,   // p <  0.6 : read 3 distinct random tuples, print the sum
    INSERT,       // p <  0.7 : insert one new tuple
    FULL_SCAN,    // p <  0.8 : SELECT sum(data_value) over the whole table, print the result
    WRITE         // p >= 0.8 : 3 updates, each touching exactly one tuple
}
