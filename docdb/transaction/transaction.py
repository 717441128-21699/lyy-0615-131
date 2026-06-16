from enum import IntEnum
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass, field


class TransactionState(IntEnum):
    ACTIVE = 1
    COMMITTED = 2
    ABORTED = 3
    PREPARING = 4


@dataclass
class UndoRecord:
    op_type: str
    doc_id: str
    old_doc: Optional[dict] = None
    new_doc: Optional[dict] = None
    index_changes: List[Tuple[str, str, object, str]] = field(default_factory=list)


class Transaction:
    def __init__(self, txn_id: int, timestamp: int, isolation_level: str = "READ_COMMITTED"):
        self.txn_id = txn_id
        self.timestamp = timestamp
        self.state = TransactionState.ACTIVE
        self.isolation_level = isolation_level
        self._undo_log: List[UndoRecord] = []
        self._write_set: Dict[str, dict] = {}
        self._read_set: List[str] = []
        self._locked_resources: Dict[str, str] = {}

    def add_undo_record(self, record: UndoRecord) -> None:
        if self.state != TransactionState.ACTIVE:
            raise RuntimeError(f"Transaction {self.txn_id} is not active")
        self._undo_log.append(record)

    def add_write(self, doc_id: str, doc: dict) -> None:
        self._write_set[doc_id] = doc

    def add_read(self, doc_id: str) -> None:
        if doc_id not in self._read_set:
            self._read_set.append(doc_id)

    def add_locked_resource(self, resource_id: str, lock_type: str) -> None:
        self._locked_resources[resource_id] = lock_type

    def get_write(self, doc_id: str) -> Optional[dict]:
        return self._write_set.get(doc_id)

    def has_write(self, doc_id: str) -> bool:
        return doc_id in self._write_set

    def undo_log(self) -> List[UndoRecord]:
        return list(self._undo_log)

    def write_set(self) -> Dict[str, dict]:
        return dict(self._write_set)

    def read_set(self) -> List[str]:
        return list(self._read_set)

    def locked_resources(self) -> Dict[str, str]:
        return dict(self._locked_resources)

    def commit(self) -> None:
        if self.state != TransactionState.ACTIVE:
            raise RuntimeError(f"Cannot commit: transaction {self.txn_id} state is {self.state}")
        self.state = TransactionState.COMMITTED

    def abort(self) -> None:
        if self.state == TransactionState.COMMITTED:
            raise RuntimeError(f"Cannot abort: transaction {self.txn_id} is already committed")
        self.state = TransactionState.ABORTED

    def is_active(self) -> bool:
        return self.state == TransactionState.ACTIVE

    def is_committed(self) -> bool:
        return self.state == TransactionState.COMMITTED

    def is_aborted(self) -> bool:
        return self.state == TransactionState.ABORTED
