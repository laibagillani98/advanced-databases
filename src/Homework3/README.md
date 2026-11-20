# Homework 3 – Part 1: Extend the benchmark

Java + PostgreSQL. A mixed workload (60 % point reads, 10 % inserts, 10 % full scans, 20 % writes)
runs as a continuous stream of transactions; throughput is measured for different numbers of threads.

## Program flow

```
main()  (StreamBenchmark)           reads the -D options, loops over thread counts / backlogs
  └─ StreamRunner.run()             one benchmark run
       ├─ Database.createDB()       drop + create + load 50,000 tuples (removes earlier inserts)
       ├─ TxnFactory.next()         creates the transactions (the dice: <0.6 / <0.7 / <0.8 / else)
       ├─ Worker (one per thread)   takes a transaction from the FIFO queue, runs it until it commits,
       │                            then puts a NEW transaction into the queue  -> constant backlog
       ├─ Stats / Snapshot          counters; the measurement window = snapshot(end) - snapshot(start)
       └─ Database.countRows()      sanity check: rows = 50,000 + committed inserts
  └─ Report                         console output, speed-up / efficiency, benchmark_results.csv
```

| File | Job |
|---|---|
| `StreamBenchmark.java` | `main`: only calls the other classes |
| `BenchmarkConfig.java` | constants (50,000 tuples, mix 0.6/0.7/0.8, ...) and the `-D` options |
| `TxnType.java`, `Txn.java` | the four transaction types and one transaction |
| `TxnFactory.java` | creates the workload (task 1.1) |
| `Database.java` | create / load the table, count rows |
| `Worker.java` | one thread = one connection; deadlock restart, bounded retry of other errors |
| `StreamRunner.java` | constant-backlog stream and measurement window (tasks 1.2, 1.3) |
| `Stats.java`, `Snapshot.java` | thread-safe counters and a copy of them at one moment |
| `BenchmarkResult.java` | numbers of one run |
| `Report.java` | printing, speed-up, CSV |
| `ConnectionFactory.java` | the connection class from Homework 2 (unchanged) |

## Compile and run

```
cd Homework3
mkdir -p /tmp/bench3
javac -d /tmp/bench3 -cp /path/to/postgresql.jar src/*.java
export DB_PASSWORD=your_password
```

Live demo (task 1.4), 5 s with printed reads, then 30 s with one status line per second:
```
java -cp /tmp/bench3:/path/to/postgresql.jar -Dthreads=4 -Dwarmup=0 -Dduration=5 StreamBenchmark
java -cp /tmp/bench3:/path/to/postgresql.jar -Dthreads=4 -Dwarmup=0 -Dduration=30 -Dverbose=false StreamBenchmark
```

Thread sweep (task 1.3) and backlog sweep (equilibrium, task 1.2):
```
java -cp /tmp/bench3:/path/to/postgresql.jar -Dthreads=1,2,4,8,16 -Dverbose=false StreamBenchmark
java -cp /tmp/bench3:/path/to/postgresql.jar -Dthreads=4 -Dbacklog=1,2,4,8,100 -Dverbose=false StreamBenchmark
```
Results are appended to `benchmark_results.csv` in the folder you run from.

Options: `threads`, `backlog`, `warmup` (5 s), `duration` (30 s), `verbose`, `ticks`, `csv` (`none` = off), `seed`.
