package adb_homework_4;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;

public class Writer extends Transaction {
	final int task;
	final int[] ids_to_update;
	final public AtomicBoolean comitted = new AtomicBoolean(false);
	final LockingTable table;
	final ArrayList<double[]> beforeImages = new ArrayList<double[]>();

	public Writer(int id, LockingTable t) {
		this.task = id;
		this.table = t;
		this.ids_to_update = new int[LockingTable.numQueriesPerTask];
		getTuplesForUpdate();
	}

	private void getTuplesForUpdate() {
		for (int q = 0; q < ids_to_update.length; q++) {
			int id;
			while (contains((id = table.rand.nextInt(table.numTuples)), this.ids_to_update)) ;
			ids_to_update[q] = id;
		}
	}

	private boolean contains(int id, int[] array) {
		for (int v : array) {
			if (v == id) {
				return true;
			}
		}
		return false;
	}

	@Override
	public void run() {
		if (table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
			table.getTableLock();
			update();
			comitted.set(true);
			table.releaseTableLock();
		} else if (table.isolationLevel == LockingTable.REPEATABLE_READ) {
			update_repeatable_read();
		} else if (table.isolationLevel == LockingTable.READ_COMMITED) {
			update_read_commited();
		} else if (table.isolationLevel == LockingTable.READ_UN_COMMITED) {
			update();
			comitted.set(true);
		} else {
			System.err.println("ISOLATION_LEVEL=" + table.isolationLevel + " currently not supported.");
			return;
		}

		System.out.println("Done task " + task + ". I am finisher number " + table.tasksFinished.incrementAndGet());
	}

	void update_repeatable_read() {
		// Task 1 mode: original behavior with no deadlock avoidance
		if (LockingTable.AVOIDANCE_MODE == 0) {
			for (int tid : ids_to_update) {
				table.getWriteLock(tid, this);
				double new_value = table.rand.nextDouble() * table.maxValue;
				table.update(tid, task, new_value);
			}
			comitted.set(true);
			for (int tid : ids_to_update) {
				table.releaseWriteLock(tid);
			}
			return;
		}
		// Task 3 mode: atomic lock-acquisition phase (all-or-nothing)
		// Task 3 mode: atomic lock-acquisition phase (all-or-nothing) with configurable backoff
		if (LockingTable.AVOIDANCE_MODE == 3) {
			int attempts = 0;
			while (!comitted.get()) {
				begin_of_transaction();
				if (table.tryAcquireAllWriteLocks(ids_to_update, this)) {
					for (int tid : ids_to_update) {
						double new_value = table.rand.nextDouble() * table.maxValue;
						table.update(tid, task, new_value);
					}
					comitted.set(true); // Mark committed BEFORE releasing locks
					for (int tid : ids_to_update) {
						table.releaseWriteLock(tid);
					}
				} else {
					attempts++;
					long sleepMs;
					if (LockingTable.BACKOFF_MODE == 0) {
						// Strategy 0: Fixed 1 ms
						sleepMs = 1;
					} else if (LockingTable.BACKOFF_MODE == 1) {
						// Strategy 1: Random backoff (1 to 10 ms)
						sleepMs = java.util.concurrent.ThreadLocalRandom.current().nextInt(1, 11);
					} else {
						// Strategy 2: Exponential backoff with jitter (capped at 50 ms)
						int maxWait = Math.min(50, 1 << Math.min(attempts, 6));
						sleepMs = java.util.concurrent.ThreadLocalRandom.current().nextInt(1, maxWait + 1);
					}
					try {
						Thread.sleep(sleepMs);
					} catch (InterruptedException e) {
						e.printStackTrace();
					}
				}
			}
			return;
		}
		// Task 2 mode: timestamp-based deadlock avoidance with rollback and retry
		while (!comitted.get()) {
			begin_of_transaction();
			beforeImages.clear();

			boolean aborted = false;
			for (int tid : ids_to_update) {
				if (!table.getWriteLockWithAvoidance(tid, this)) {
					rollback();
					aborted = true;
					break;
				}
				double new_value = table.rand.nextDouble() * table.maxValue;
				double[] before = table.update(tid, task, new_value);
				beforeImages.add(before);

				if (isRolledBack()) {
					rollback();
					aborted = true;
					break;
				}
			}

			if (!aborted) {
				comitted.set(true); // Mark committed BEFORE releasing locks
				for (int tid : ids_to_update) {
					table.releaseWriteLock(tid);
				}
			}
		}
	}

	void update_read_commited() {
		for (int tid : ids_to_update) {
			table.getWriteLock(tid, this);
			double new_value = table.rand.nextDouble() * table.maxValue;
			table.update(tid, task, new_value);
		}
		comitted.set(true);
		for (int tid : ids_to_update) {
			table.releaseWriteLock(tid);
		}
	}

	private void update() {
		for (int tid : ids_to_update) {
			double new_value = table.rand.nextDouble() * table.maxValue;
			table.update(tid, task, new_value);
		}
	}

	public String toString() {
		return "Task " + task + " updating "
				+ ((ids_to_update.length < 10) ? Arrays.toString(ids_to_update)
						: "[" + ids_to_update[0] + ", " + ids_to_update[1] + ", " + ids_to_update[2] + ", ... ");
	}

	@Override
	public boolean rollback() {
		for (int i = this.myWriteLocks.size() - 1; i >= 0; i--) {
			int tid = this.myWriteLocks.get(i);
			if (i < this.beforeImages.size()) {
				double[] beforeImage = this.beforeImages.get(i);
				this.table.restoreOldTupleValues(beforeImage, tid); // restore first
			}
			this.table.releaseWriteLock(tid); // then release
		}
		if (!this.myReadLocks.isEmpty()) {
			for (int tid : myReadLocks) {
				this.table.releaseReadLock(tid);
			}
		}
		this.myWriteLocks.clear();
		this.myReadLocks.clear();
		this.beforeImages.clear();
		return true;
	}
}