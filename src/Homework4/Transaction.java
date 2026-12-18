package adb_homework_4;

import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public abstract class Transaction implements Runnable {
	private static final AtomicLong TIMESTAMP_GEN = new AtomicLong(0);

	/** Smaller timestamp = older transaction. */
	final long timestamp = TIMESTAMP_GEN.incrementAndGet();

	ArrayList<Integer> myReadLocks = new ArrayList<Integer>();
	ArrayList<Integer> myWriteLocks = new ArrayList<Integer>();
	AtomicBoolean isRolledBack = new AtomicBoolean(false);

	public boolean begin_of_transaction() {
		myReadLocks.clear();
		myWriteLocks.clear();
		isRolledBack.set(false);
		return true;
	}

	public ArrayList<Integer> myReadLocks() {
		return this.myReadLocks;
	}

	public ArrayList<Integer> myWriteLocks() {
		return this.myWriteLocks;
	}

	public abstract boolean rollback();

	public void readLockGranted(final int id) {
		myReadLocks.add(id);
	}

	public void writeLockGranted(final int id) {
		myWriteLocks.add(id);
	}

	public boolean isRolledBack() {
		return this.isRolledBack.get();
	}

	/** Lazy cancellation: signal this transaction to abort and roll back. */
	public void askForAbort() {
		this.isRolledBack.set(true);
	}

	public long getTimestamp() {
		return this.timestamp;
	}
}