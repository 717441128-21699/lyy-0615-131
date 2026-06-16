from enum import IntEnum
from typing import Dict, Set, Optional, List
import threading


class LockType(IntEnum):
    SHARED = 1
    EXCLUSIVE = 2


class DeadlockError(Exception):
    pass


class LockManager:
    def __init__(self):
        self._locks: Dict[str, Dict[LockType, Set[int]]] = {}
        self._wait_queue: Dict[str, List["LockRequest"]] = {}
        self._txn_timestamps: Dict[int, int] = {}
        self._lock = threading.Lock()

    def register_transaction(self, txn_id: int, timestamp: int) -> None:
        with self._lock:
            self._txn_timestamps[txn_id] = timestamp

    def unregister_transaction(self, txn_id: int) -> None:
        with self._lock:
            self._txn_timestamps.pop(txn_id, None)
            for resource_id in list(self._locks.keys()):
                for lock_type in list(self._locks[resource_id].keys()):
                    self._locks[resource_id][lock_type].discard(txn_id)
                    if not self._locks[resource_id][lock_type]:
                        del self._locks[resource_id][lock_type]
                if not self._locks[resource_id]:
                    del self._locks[resource_id]

            for resource_id in list(self._wait_queue.keys()):
                self._wait_queue[resource_id] = [
                    req for req in self._wait_queue[resource_id] if req.txn_id != txn_id
                ]
                if not self._wait_queue[resource_id]:
                    del self._wait_queue[resource_id]

    def acquire_lock(self, txn_id: int, resource_id: str,
                     lock_type: LockType) -> bool:
        with self._lock:
            if txn_id not in self._txn_timestamps:
                raise ValueError(f"Transaction {txn_id} not registered")

            if resource_id not in self._locks:
                self._locks[resource_id] = {}

            resource_locks = self._locks[resource_id]

            if lock_type == LockType.SHARED:
                if LockType.EXCLUSIVE not in resource_locks:
                    if LockType.SHARED not in resource_locks:
                        resource_locks[LockType.SHARED] = set()
                    resource_locks[LockType.SHARED].add(txn_id)
                    return True

                exclusive_holders = resource_locks[LockType.EXCLUSIVE]
                holder_id = next(iter(exclusive_holders))
                if not self._wait_die(txn_id, holder_id):
                    return False

                if LockType.SHARED not in resource_locks:
                    resource_locks[LockType.SHARED] = set()
                resource_locks[LockType.SHARED].add(txn_id)
                return True

            if lock_type == LockType.EXCLUSIVE:
                has_shared = LockType.SHARED in resource_locks and resource_locks[LockType.SHARED]
                has_exclusive = LockType.EXCLUSIVE in resource_locks and resource_locks[LockType.EXCLUSIVE]

                if not has_shared and not has_exclusive:
                    resource_locks[LockType.EXCLUSIVE] = {txn_id}
                    return True

                if has_exclusive:
                    holder_id = next(iter(resource_locks[LockType.EXCLUSIVE]))
                    if holder_id == txn_id:
                        return True
                    if not self._wait_die(txn_id, holder_id):
                        return False

                if has_shared:
                    for holder_id in resource_locks[LockType.SHARED]:
                        if holder_id == txn_id:
                            continue
                        if not self._wait_die(txn_id, holder_id):
                            return False

                resource_locks[LockType.EXCLUSIVE] = {txn_id}
                return True

    def _wait_die(self, requester_id: int, holder_id: int) -> bool:
        requester_ts = self._txn_timestamps.get(requester_id, 0)
        holder_ts = self._txn_timestamps.get(holder_id, 0)

        if requester_ts < holder_ts:
            return True
        else:
            raise DeadlockError(
                f"Deadlock avoided: young transaction {requester_id} (ts={requester_ts}) "
                f"dies waiting for old transaction {holder_id} (ts={holder_ts})"
            )

    def release_lock(self, txn_id: int, resource_id: str) -> None:
        with self._lock:
            if resource_id not in self._locks:
                return

            resource_locks = self._locks[resource_id]

            for lock_type in list(resource_locks.keys()):
                resource_locks[lock_type].discard(txn_id)
                if not resource_locks[lock_type]:
                    del resource_locks[lock_type]

            if not resource_locks:
                del self._locks[resource_id]

    def release_all_locks(self, txn_id: int) -> None:
        self.unregister_transaction(txn_id)

    def has_lock(self, txn_id: int, resource_id: str,
                 lock_type: LockType) -> bool:
        with self._lock:
            if resource_id not in self._locks:
                return False

            resource_locks = self._locks[resource_id]

            if lock_type == LockType.SHARED:
                if LockType.SHARED in resource_locks:
                    return txn_id in resource_locks[LockType.SHARED]
                if LockType.EXCLUSIVE in resource_locks:
                    return txn_id in resource_locks[LockType.EXCLUSIVE]
                return False

            if lock_type == LockType.EXCLUSIVE:
                if LockType.EXCLUSIVE in resource_locks:
                    return txn_id in resource_locks[LockType.EXCLUSIVE]
                return False

    def upgrade_lock(self, txn_id: int, resource_id: str) -> bool:
        with self._lock:
            if resource_id not in self._locks:
                return False

            resource_locks = self._locks[resource_id]

            if LockType.SHARED not in resource_locks:
                return False

            if txn_id not in resource_locks[LockType.SHARED]:
                return False

            if len(resource_locks[LockType.SHARED]) == 1:
                del resource_locks[LockType.SHARED]
                resource_locks[LockType.EXCLUSIVE] = {txn_id}
                return True

            other_holders = [h for h in resource_locks[LockType.SHARED] if h != txn_id]
            for holder_id in other_holders:
                if not self._wait_die(txn_id, holder_id):
                    return False

            resource_locks[LockType.SHARED].clear()
            del resource_locks[LockType.SHARED]
            resource_locks[LockType.EXCLUSIVE] = {txn_id}
            return True

    def get_locks_for_txn(self, txn_id: int) -> List[str]:
        with self._lock:
            resources = []
            for resource_id, locks in self._locks.items():
                for lock_type, holders in locks.items():
                    if txn_id in holders:
                        resources.append(f"{resource_id}:{lock_type.name}")
            return resources

    def clear(self) -> None:
        with self._lock:
            self._locks.clear()
            self._wait_queue.clear()
            self._txn_timestamps.clear()


class LockRequest:
    def __init__(self, txn_id: int, lock_type: LockType):
        self.txn_id = txn_id
        self.lock_type = lock_type
