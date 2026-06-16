import threading
from typing import Dict, Optional, Callable

from docdb.transaction.lock_manager import LockManager, LockType, DeadlockError
from docdb.transaction.transaction import Transaction, TransactionState, UndoRecord
from docdb.wal.wal import WAL, WALEntryType


class TransactionManager:
    def __init__(self, wal: WAL, lock_manager: LockManager = None):
        self._wal = wal
        self._lock_manager = lock_manager or LockManager()
        self._transactions: Dict[int, Transaction] = {}
        self._txn_counter = 0
        self._timestamp_counter = 0
        self._lock = threading.Lock()
        self._commit_callbacks: Dict[int, Callable] = {}
        self._abort_callbacks: Dict[int, Callable] = {}

    def begin_transaction(self, isolation_level: str = "READ_COMMITTED") -> Transaction:
        with self._lock:
            self._txn_counter += 1
            self._timestamp_counter += 1
            txn_id = self._txn_counter
            timestamp = self._timestamp_counter

            txn = Transaction(txn_id, timestamp, isolation_level)
            self._transactions[txn_id] = txn

            self._lock_manager.register_transaction(txn_id, timestamp)
            self._wal.begin_transaction(txn_id)

            return txn

    def get_transaction(self, txn_id: int) -> Optional[Transaction]:
        return self._transactions.get(txn_id)

    def acquire_lock(self, txn_id: int, resource_id: str,
                     lock_type: LockType) -> bool:
        txn = self._transactions.get(txn_id)
        if txn is None:
            raise ValueError(f"Transaction {txn_id} not found")

        if not txn.is_active():
            raise RuntimeError(f"Transaction {txn_id} is not active")

        try:
            result = self._lock_manager.acquire_lock(txn_id, resource_id, lock_type)
            if result:
                txn.add_locked_resource(resource_id, lock_type.name)
            return result
        except DeadlockError:
            self.abort_transaction(txn_id)
            raise

    def upgrade_lock(self, txn_id: int, resource_id: str) -> bool:
        txn = self._transactions.get(txn_id)
        if txn is None:
            raise ValueError(f"Transaction {txn_id} not found")

        if not txn.is_active():
            raise RuntimeError(f"Transaction {txn_id} is not active")

        try:
            result = self._lock_manager.upgrade_lock(txn_id, resource_id)
            if result:
                txn.add_locked_resource(resource_id, LockType.EXCLUSIVE.name)
            return result
        except DeadlockError:
            self.abort_transaction(txn_id)
            raise

    def release_lock(self, txn_id: int, resource_id: str) -> None:
        self._lock_manager.release_lock(txn_id, resource_id)

    def add_undo_record(self, txn_id: int, record: UndoRecord) -> None:
        txn = self._transactions.get(txn_id)
        if txn is None:
            raise ValueError(f"Transaction {txn_id} not found")
        txn.add_undo_record(record)

    def add_write(self, txn_id: int, doc_id: str, doc: dict) -> None:
        txn = self._transactions.get(txn_id)
        if txn is None:
            raise ValueError(f"Transaction {txn_id} not found")
        txn.add_write(doc_id, doc)

    def add_read(self, txn_id: int, doc_id: str) -> None:
        txn = self._transactions.get(txn_id)
        if txn is None:
            raise ValueError(f"Transaction {txn_id} not found")
        txn.add_read(doc_id)

    def get_write(self, txn_id: int, doc_id: str) -> Optional[dict]:
        txn = self._transactions.get(txn_id)
        if txn is None:
            return None
        return txn.get_write(doc_id)

    def has_write(self, txn_id: int, doc_id: str) -> bool:
        txn = self._transactions.get(txn_id)
        if txn is None:
            return False
        return txn.has_write(doc_id)

    def commit_transaction(self, txn_id: int) -> None:
        txn = self._transactions.get(txn_id)
        if txn is None:
            raise ValueError(f"Transaction {txn_id} not found")

        if not txn.is_active():
            raise RuntimeError(f"Transaction {txn_id} is not active")

        self._wal.commit_transaction(txn_id)

        txn.commit()

        if txn_id in self._commit_callbacks:
            self._commit_callbacks[txn_id](txn)

        self._lock_manager.release_all_locks(txn_id)

        del self._transactions[txn_id]
        self._commit_callbacks.pop(txn_id, None)
        self._abort_callbacks.pop(txn_id, None)

    def abort_transaction(self, txn_id: int) -> None:
        txn = self._transactions.get(txn_id)
        if txn is None:
            return

        if txn.is_committed():
            raise RuntimeError(f"Cannot abort committed transaction {txn_id}")

        self._wal.rollback_transaction(txn_id)

        txn.abort()

        if txn_id in self._abort_callbacks:
            self._abort_callbacks[txn_id](txn)

        self._lock_manager.release_all_locks(txn_id)

        del self._transactions[txn_id]
        self._commit_callbacks.pop(txn_id, None)
        self._abort_callbacks.pop(txn_id, None)

    def set_commit_callback(self, txn_id: int, callback: Callable) -> None:
        self._commit_callbacks[txn_id] = callback

    def set_abort_callback(self, txn_id: int, callback: Callable) -> None:
        self._abort_callbacks[txn_id] = callback

    def active_transactions(self) -> Dict[int, Transaction]:
        return dict(self._transactions)

    def active_count(self) -> int:
        return len(self._transactions)

    def get_lock_manager(self) -> LockManager:
        return self._lock_manager

    def clear(self) -> None:
        self._transactions.clear()
        self._lock_manager.clear()
        self._txn_counter = 0
        self._timestamp_counter = 0
        self._commit_callbacks.clear()
        self._abort_callbacks.clear()
