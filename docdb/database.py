import os
import threading
from typing import Dict, List, Optional, Any, Generator, Tuple
from contextlib import contextmanager

from docdb.storage.document_store import DocumentStore
from docdb.index.index_manager import IndexManager
from docdb.wal.wal import WAL, WALEntryType
from docdb.transaction.transaction_manager import TransactionManager
from docdb.transaction.lock_manager import LockType, DeadlockError
from docdb.transaction.transaction import Transaction, TransactionState, UndoRecord
from docdb.query.query_planner import QueryPlanner, QueryPlan, QueryType
from docdb.recovery.recovery import RecoveryManager
from docdb.utils import generate_id, get_field_value


class Collection:
    def __init__(self, name: str, db: "DocDB"):
        self.name = name
        self._db = db

    def insert_one(self, doc: dict) -> str:
        return self._db.insert_one(self.name, doc)

    def insert_many(self, docs: List[dict]) -> List[str]:
        return self._db.insert_many(self.name, docs)

    def find_one(self, query: dict = None) -> Optional[dict]:
        return self._db.find_one(self.name, query)

    def find(self, query: dict = None) -> List[dict]:
        return self._db.find(self.name, query)

    def find_iter(self, query: dict = None) -> Generator[dict, None, None]:
        return self._db.find_iter(self.name, query)

    def update_one(self, query: dict, update: dict) -> int:
        return self._db.update_one(self.name, query, update)

    def update_many(self, query: dict, update: dict) -> int:
        return self._db.update_many(self.name, query, update)

    def delete_one(self, query: dict) -> int:
        return self._db.delete_one(self.name, query)

    def delete_many(self, query: dict) -> int:
        return self._db.delete_many(self.name, query)

    def count(self, query: dict = None) -> int:
        return self._db.count(self.name, query)

    def create_index(self, name: str, field: str) -> None:
        self._db.create_index(self.name, name, field)

    def drop_index(self, name: str) -> None:
        self._db.drop_index(self.name, name)

    def list_indexes(self) -> List[str]:
        return self._db.list_indexes(self.name)

    def explain(self, query: dict) -> dict:
        return self._db.explain(self.name, query)

    def find_by_id(self, doc_id: str) -> Optional[dict]:
        return self._db.find_by_id(self.name, doc_id)

    def update_by_id(self, doc_id: str, update: dict) -> bool:
        return self._db.update_by_id(self.name, doc_id, update)

    def delete_by_id(self, doc_id: str) -> bool:
        return self._db.delete_by_id(self.name, doc_id)


class DocDB:
    def __init__(self, data_dir: str):
        self.data_dir = os.path.abspath(data_dir)
        self._lock = threading.Lock()
        self._collections: Dict[str, "_CollectionInternal"] = {}
        self._initialized = False

    def open(self) -> None:
        os.makedirs(self.data_dir, exist_ok=True)

        with self._lock:
            self._load_collections()
            self._initialized = True

    def close(self) -> None:
        with self._lock:
            for col in self._collections.values():
                col.close()
            self._collections.clear()
            self._initialized = False

    def _load_collections(self) -> None:
        meta_file = os.path.join(self.data_dir, "collections.json")
        if os.path.exists(meta_file):
            import json
            with open(meta_file, "r", encoding="utf-8") as f:
                meta = json.load(f)
                for name in meta.get("collections", []):
                    self._open_collection(name)

    def _save_collections(self) -> None:
        meta_file = os.path.join(self.data_dir, "collections.json")
        import json
        meta = {
            "collections": list(self._collections.keys())
        }
        with open(meta_file, "w", encoding="utf-8") as f:
            json.dump(meta, f, indent=2)

    def _open_collection(self, name: str) -> "_CollectionInternal":
        col_dir = os.path.join(self.data_dir, name)
        col = _CollectionInternal(name, col_dir)
        col.open()
        self._collections[name] = col
        return col

    def get_collection(self, name: str) -> Collection:
        with self._lock:
            if name not in self._collections:
                self._open_collection(name)
                self._save_collections()
        return Collection(name, self)

    def __getitem__(self, name: str) -> Collection:
        return self.get_collection(name)

    def __getattr__(self, name: str) -> Collection:
        if name.startswith("_"):
            raise AttributeError(name)
        return self.get_collection(name)

    def list_collections(self) -> List[str]:
        with self._lock:
            return list(self._collections.keys())

    def _get_collection_internal(self, name: str) -> "_CollectionInternal":
        with self._lock:
            if name not in self._collections:
                self._open_collection(name)
                self._save_collections()
            return self._collections[name]

    @contextmanager
    def transaction(self, collection_name: str = "default"):
        col = self._get_collection_internal(collection_name)
        txn = col.txn_manager.begin_transaction()

        try:
            yield txn
            col.txn_manager.commit_transaction(txn.txn_id)
        except Exception:
            col.undo_transaction(txn)
            col.txn_manager.abort_transaction(txn.txn_id)
            raise

    def insert_one(self, collection_name: str, doc: dict) -> str:
        col = self._get_collection_internal(collection_name)

        txn = col.txn_manager.begin_transaction()
        try:
            result = col.insert_one(doc, txn)
            col.txn_manager.commit_transaction(txn.txn_id)
            return result
        except Exception:
            col.undo_transaction(txn)
            col.txn_manager.abort_transaction(txn.txn_id)
            raise

    def insert_many(self, collection_name: str, docs: List[dict]) -> List[str]:
        col = self._get_collection_internal(collection_name)

        txn = col.txn_manager.begin_transaction()
        try:
            results = [col.insert_one(doc, txn) for doc in docs]
            col.txn_manager.commit_transaction(txn.txn_id)
            return results
        except Exception:
            col.undo_transaction(txn)
            col.txn_manager.abort_transaction(txn.txn_id)
            raise

    def find_one(self, collection_name: str, query: dict = None) -> Optional[dict]:
        col = self._get_collection_internal(collection_name)
        return col.find_one(query)

    def find(self, collection_name: str, query: dict = None) -> List[dict]:
        col = self._get_collection_internal(collection_name)
        return list(col.find_iter(query))

    def find_iter(self, collection_name: str, query: dict = None) -> Generator[dict, None, None]:
        col = self._get_collection_internal(collection_name)
        return col.find_iter(query)

    def update_one(self, collection_name: str, query: dict, update: dict) -> int:
        col = self._get_collection_internal(collection_name)

        txn = col.txn_manager.begin_transaction()
        try:
            result = col.update_one(query, update, txn)
            col.txn_manager.commit_transaction(txn.txn_id)
            return result
        except Exception:
            col.undo_transaction(txn)
            col.txn_manager.abort_transaction(txn.txn_id)
            raise

    def update_many(self, collection_name: str, query: dict, update: dict) -> int:
        col = self._get_collection_internal(collection_name)

        txn = col.txn_manager.begin_transaction()
        try:
            result = col.update_many(query, update, txn)
            col.txn_manager.commit_transaction(txn.txn_id)
            return result
        except Exception:
            col.undo_transaction(txn)
            col.txn_manager.abort_transaction(txn.txn_id)
            raise

    def delete_one(self, collection_name: str, query: dict) -> int:
        col = self._get_collection_internal(collection_name)

        txn = col.txn_manager.begin_transaction()
        try:
            result = col.delete_one(query, txn)
            col.txn_manager.commit_transaction(txn.txn_id)
            return result
        except Exception:
            col.undo_transaction(txn)
            col.txn_manager.abort_transaction(txn.txn_id)
            raise

    def delete_many(self, collection_name: str, query: dict) -> int:
        col = self._get_collection_internal(collection_name)

        txn = col.txn_manager.begin_transaction()
        try:
            result = col.delete_many(query, txn)
            col.txn_manager.commit_transaction(txn.txn_id)
            return result
        except Exception:
            col.undo_transaction(txn)
            col.txn_manager.abort_transaction(txn.txn_id)
            raise

    def count(self, collection_name: str, query: dict = None) -> int:
        col = self._get_collection_internal(collection_name)
        return col.count(query)

    def create_index(self, collection_name: str, name: str, field: str) -> None:
        col = self._get_collection_internal(collection_name)
        col.create_index(name, field)

    def drop_index(self, collection_name: str, name: str) -> None:
        col = self._get_collection_internal(collection_name)
        col.drop_index(name)

    def list_indexes(self, collection_name: str) -> List[str]:
        col = self._get_collection_internal(collection_name)
        return col.list_indexes()

    def explain(self, collection_name: str, query: dict) -> dict:
        col = self._get_collection_internal(collection_name)
        return col.explain(query)

    def find_by_id(self, collection_name: str, doc_id: str) -> Optional[dict]:
        col = self._get_collection_internal(collection_name)
        return col.find_by_id(doc_id)

    def update_by_id(self, collection_name: str, doc_id: str, update: dict) -> bool:
        col = self._get_collection_internal(collection_name)

        txn = col.txn_manager.begin_transaction()
        try:
            result = col.update_by_id(doc_id, update, txn)
            col.txn_manager.commit_transaction(txn.txn_id)
            return result
        except Exception:
            col.undo_transaction(txn)
            col.txn_manager.abort_transaction(txn.txn_id)
            raise

    def delete_by_id(self, collection_name: str, doc_id: str) -> bool:
        col = self._get_collection_internal(collection_name)

        txn = col.txn_manager.begin_transaction()
        try:
            result = col.delete_by_id(doc_id, txn)
            col.txn_manager.commit_transaction(txn.txn_id)
            return result
        except Exception:
            col.undo_transaction(txn)
            col.txn_manager.abort_transaction(txn.txn_id)
            raise

    def recover(self) -> Tuple[int, int]:
        total_redo = 0
        total_undo = 0
        with self._lock:
            for col in self._collections.values():
                redo, undo = col.recover()
                total_redo += redo
                total_undo += undo
        return total_redo, total_undo

    def checkpoint(self) -> None:
        with self._lock:
            for col in self._collections.values():
                col.checkpoint()


class _CollectionInternal:
    def __init__(self, name: str, data_dir: str):
        self.name = name
        self.data_dir = data_dir
        self.doc_store: Optional[DocumentStore] = None
        self.index_manager: Optional[IndexManager] = None
        self.wal: Optional[WAL] = None
        self.txn_manager: Optional[TransactionManager] = None
        self.query_planner: Optional[QueryPlanner] = None
        self.recovery_manager: Optional[RecoveryManager] = None

    def open(self) -> None:
        os.makedirs(self.data_dir, exist_ok=True)

        self.doc_store = DocumentStore(self.data_dir)
        self.index_manager = IndexManager(self.data_dir)
        self.wal = WAL(self.data_dir)
        self.txn_manager = TransactionManager(self.wal)
        self.query_planner = QueryPlanner(self.index_manager)
        self.recovery_manager = RecoveryManager(
            self.data_dir, self.wal, self.doc_store, self.index_manager
        )

        self.doc_store.open()
        self.index_manager.open()
        self.wal.open()

        redo, undo = self.recovery_manager.recover()

        self.txn_manager.clear()

    def close(self) -> None:
        if self.recovery_manager:
            try:
                self.recovery_manager.create_checkpoint()
            except Exception:
                pass

        if self.doc_store:
            self.doc_store.close()
        if self.index_manager:
            self.index_manager.close()
        if self.wal:
            self.wal.close()

    def recover(self) -> Tuple[int, int]:
        if self.recovery_manager:
            return self.recovery_manager.recover()
        return 0, 0

    def checkpoint(self) -> None:
        if self.recovery_manager:
            self.recovery_manager.create_checkpoint()

    def insert_one(self, doc: dict, txn: Transaction) -> str:
        if not txn.is_active():
            raise RuntimeError("Transaction is not active")

        doc_id = doc.get("_id", generate_id())
        doc = dict(doc)
        doc["_id"] = doc_id

        resource_id = f"doc:{doc_id}"
        self.txn_manager.acquire_lock(txn.txn_id, resource_id, LockType.EXCLUSIVE)

        old_doc = self.doc_store.get(doc_id) if self.doc_store.exists(doc_id) else None

        self.wal.log_insert(txn.txn_id, doc_id, doc)

        self.doc_store.insert(doc, doc_id)

        self.index_manager.on_document_insert(doc_id, doc)

        for index_name in self.index_manager.get_index_names():
            field_path = self.index_manager.get_index_field(index_name)
            if field_path:
                value = get_field_value(doc, field_path)
                if value is not None:
                    self.wal.log_index_insert(txn.txn_id, index_name, value, doc_id)

        undo_record = UndoRecord(
            op_type="insert",
            doc_id=doc_id,
            old_doc=old_doc,
            new_doc=doc
        )
        txn.add_undo_record(undo_record)
        txn.add_write(doc_id, doc)

        return doc_id

    def find_one(self, query: dict = None, txn: Transaction = None) -> Optional[dict]:
        for doc in self.find_iter(query, txn):
            return doc
        return None

    def find_iter(self, query: dict = None, txn: Transaction = None) -> Generator[dict, None, None]:
        total_docs = self.doc_store.count()
        plan = self.query_planner.plan_query(query or {}, total_docs)

        if plan.query_type == QueryType.FULL_SCAN:
            yield from self._full_scan(query, txn)
        elif plan.query_type == QueryType.INDEX_SCAN:
            yield from self._index_scan(plan, query, txn)
        else:
            yield from self._index_range_scan(plan, query, txn)

    def _full_scan(self, query: dict, txn: Transaction = None):
        for doc_id, doc in self.doc_store.scan_all():
            if txn:
                resource_id = f"doc:{doc_id}"
                if not self.txn_manager.get_lock_manager().has_lock(
                        txn.txn_id, resource_id, LockType.SHARED
                ):
                    self.txn_manager.acquire_lock(
                        txn.txn_id, resource_id, LockType.SHARED
                    )

                updated_doc = txn.get_write(doc_id)
                if updated_doc is not None:
                    if updated_doc is None:
                        continue
                    doc = updated_doc

                txn.add_read(doc_id)

            if self.query_planner.evaluate_query(doc, query or {}):
                yield doc

    def _index_scan(self, plan: QueryPlan, query: dict, txn: Transaction = None):
        doc_ids = self.index_manager.search_index(plan.index_name, plan.start_key)
        if not doc_ids:
            return

        for doc_id in doc_ids:
            if txn:
                resource_id = f"doc:{doc_id}"
                self.txn_manager.acquire_lock(
                    txn.txn_id, resource_id, LockType.SHARED
                )

                txn.add_read(doc_id)

                updated_doc = txn.get_write(doc_id)
                if updated_doc is not None:
                    if updated_doc is None:
                        continue
                    if self.query_planner.evaluate_query(updated_doc, query or {}):
                        yield updated_doc
                    continue

            doc = self.doc_store.get(doc_id)
            if doc:
                if self.query_planner.evaluate_query(doc, query or {}):
                    yield doc

    def _index_range_scan(self, plan: QueryPlan, query: dict, txn: Transaction = None):
        doc_ids = self.index_manager.range_search_index(
            plan.index_name,
            plan.start_key, plan.end_key,
            plan.include_start, plan.include_end
        )
        if not doc_ids:
            return

        seen = set()
        for doc_id in doc_ids:
            if doc_id in seen:
                continue
            seen.add(doc_id)

            if txn:
                resource_id = f"doc:{doc_id}"
                self.txn_manager.acquire_lock(
                    txn.txn_id, resource_id, LockType.SHARED
                )
                txn.add_read(doc_id)

                updated_doc = txn.get_write(doc_id)
                if updated_doc is not None:
                    if updated_doc is None:
                        continue
                    if self.query_planner.evaluate_query(updated_doc, query or {}):
                        yield updated_doc
                    continue

            doc = self.doc_store.get(doc_id)
            if doc:
                if self.query_planner.evaluate_query(doc, query or {}):
                    yield doc

    def update_one(self, query: dict, update: dict, txn: Transaction) -> int:
        count = 0
        for doc_id, doc in self._find_docs_for_update(query, txn):
            self._update_document(doc_id, doc, update, txn)
            count += 1
            break
        return count

    def update_many(self, query: dict, update: dict, txn: Transaction) -> int:
        count = 0
        for doc_id, doc in self._find_docs_for_update(query, txn):
            self._update_document(doc_id, doc, update, txn)
            count += 1
        return count

    def _find_docs_for_update(self, query: dict, txn: Transaction):
        total_docs = self.doc_store.count()
        plan = self.query_planner.plan_query(query or {}, total_docs)

        if plan.query_type == QueryType.FULL_SCAN:
            for doc_id, doc in self.doc_store.scan_all():
                if self.query_planner.evaluate_query(doc, query or {}):
                    resource_id = f"doc:{doc_id}"
                    self.txn_manager.acquire_lock(
                        txn.txn_id, resource_id, LockType.SHARED
                    )
                    yield doc_id, doc
        else:
            doc_ids = []
            if plan.query_type == QueryType.INDEX_SCAN:
                result = self.index_manager.search_index(plan.index_name, plan.start_key)
                if result:
                    doc_ids = result
            else:
                result = self.index_manager.range_search_index(
                    plan.index_name,
                    plan.start_key, plan.end_key,
                    plan.include_start, plan.include_end
                )
                if result:
                    doc_ids = result

            seen = set()
            for doc_id in doc_ids:
                if doc_id in seen:
                    continue
                seen.add(doc_id)
                doc = self.doc_store.get(doc_id)
                if doc and self.query_planner.evaluate_query(doc, query or {}):
                    resource_id = f"doc:{doc_id}"
                    self.txn_manager.acquire_lock(
                        txn.txn_id, resource_id, LockType.SHARED
                    )
                    yield doc_id, doc

    def _update_document(self, doc_id: str, old_doc: dict, update: dict, txn: Transaction) -> None:
        resource_id = f"doc:{doc_id}"
        self.txn_manager.upgrade_lock(txn.txn_id, resource_id)

        new_doc = dict(old_doc)

        if "$set" in update:
            for field, value in update["$set"].items():
                parts = field.split(".")
                d = new_doc
                for part in parts[:-1]:
                    if part not in d or not isinstance(d[part], dict):
                        d[part] = {}
                    d = d[part]
                d[parts[-1]] = value

        if "$unset" in update:
            for field in update["$unset"]:
                parts = field.split(".")
                d = new_doc
                for part in parts[:-1]:
                    if part not in d or not isinstance(d[part], dict):
                        break
                    d = d[part]
                else:
                    d.pop(parts[-1], None)

        new_doc["_id"] = doc_id

        self.wal.log_update(txn.txn_id, doc_id, old_doc, new_doc)

        self.index_manager.on_document_update(doc_id, old_doc, new_doc)

        for index_name in self.index_manager.get_index_names():
            field_path = self.index_manager.get_index_field(index_name)
            if field_path:
                old_value = get_field_value(old_doc, field_path)
                new_value = get_field_value(new_doc, field_path)

                if old_value != new_value:
                    if old_value is not None:
                        self.wal.log_index_delete(txn.txn_id, index_name, old_value, doc_id)
                    if new_value is not None:
                        self.wal.log_index_insert(txn.txn_id, index_name, new_value, doc_id)

        self.doc_store.update(doc_id, new_doc)

        undo_record = UndoRecord(
            op_type="update",
            doc_id=doc_id,
            old_doc=old_doc,
            new_doc=new_doc
        )
        txn.add_undo_record(undo_record)
        txn.add_write(doc_id, new_doc)

    def delete_one(self, query: dict, txn: Transaction) -> int:
        count = 0
        for doc_id, doc in self._find_docs_for_update(query, txn):
            self._delete_document(doc_id, doc, txn)
            count += 1
            break
        return count

    def delete_many(self, query: dict, txn: Transaction) -> int:
        count = 0
        for doc_id, doc in self._find_docs_for_update(query, txn):
            self._delete_document(doc_id, doc, txn)
            count += 1
        return count

    def _delete_document(self, doc_id: str, doc: dict, txn: Transaction) -> None:
        resource_id = f"doc:{doc_id}"
        self.txn_manager.upgrade_lock(txn.txn_id, resource_id)

        self.wal.log_delete(txn.txn_id, doc_id, doc)

        self.index_manager.on_document_delete(doc_id, doc)

        for index_name in self.index_manager.get_index_names():
            field_path = self.index_manager.get_index_field(index_name)
            if field_path:
                value = get_field_value(doc, field_path)
                if value is not None:
                    self.wal.log_index_delete(txn.txn_id, index_name, value, doc_id)

        self.doc_store.delete(doc_id)

        undo_record = UndoRecord(
            op_type="delete",
            doc_id=doc_id,
            old_doc=doc,
            new_doc=None
        )
        txn.add_undo_record(undo_record)
        txn.add_write(doc_id, None)

    def count(self, query: dict = None, txn: Transaction = None) -> int:
        if not query:
            return self.doc_store.count()

        count = 0
        for _ in self.find_iter(query, txn):
            count += 1
        return count

    def create_index(self, name: str, field: str) -> None:
        documents = list(self.doc_store.scan_all())
        self.index_manager.create_index(name, field, documents)

    def drop_index(self, name: str) -> None:
        self.index_manager.drop_index(name)

    def list_indexes(self) -> List[str]:
        return self.index_manager.get_index_names()

    def explain(self, query: dict) -> dict:
        total_docs = self.doc_store.count()
        return self.query_planner.explain(query or {}, total_docs)

    def find_by_id(self, doc_id: str, txn: Transaction = None) -> Optional[dict]:
        if txn:
            resource_id = f"doc:{doc_id}"
            self.txn_manager.acquire_lock(
                txn.txn_id, resource_id, LockType.SHARED
            )
            txn.add_read(doc_id)

            updated_doc = txn.get_write(doc_id)
            if updated_doc is not None:
                return updated_doc

        return self.doc_store.get(doc_id)

    def update_by_id(self, doc_id: str, update: dict, txn: Transaction) -> bool:
        doc = self.doc_store.get(doc_id)
        if not doc:
            return False

        resource_id = f"doc:{doc_id}"
        self.txn_manager.acquire_lock(
            txn.txn_id, resource_id, LockType.EXCLUSIVE
        )

        self._update_document(doc_id, doc, update, txn)
        return True

    def delete_by_id(self, doc_id: str, txn: Transaction) -> bool:
        doc = self.doc_store.get(doc_id)
        if not doc:
            return False

        resource_id = f"doc:{doc_id}"
        self.txn_manager.acquire_lock(
            txn.txn_id, resource_id, LockType.EXCLUSIVE
        )

        self._delete_document(doc_id, doc, txn)
        return True

    def undo_transaction(self, txn: Transaction) -> None:
        undo_records = txn.undo_log()
        for record in reversed(undo_records):
            if record.op_type == "insert":
                self._undo_insert(record)
            elif record.op_type == "update":
                self._undo_update(record)
            elif record.op_type == "delete":
                self._undo_delete(record)

    def _undo_insert(self, record: UndoRecord) -> None:
        doc_id = record.doc_id
        if self.doc_store.exists(doc_id):
            doc = self.doc_store.get(doc_id)
            if doc:
                self.index_manager.on_document_delete(doc_id, doc)
            self.doc_store.delete(doc_id)

    def _undo_update(self, record: UndoRecord) -> None:
        doc_id = record.doc_id
        if record.old_doc is not None:
            if self.doc_store.exists(doc_id):
                current_doc = self.doc_store.get(doc_id)
                if current_doc:
                    self.index_manager.on_document_delete(doc_id, current_doc)
            self.doc_store.update(doc_id, record.old_doc)
            self.index_manager.on_document_insert(doc_id, record.old_doc)

    def _undo_delete(self, record: UndoRecord) -> None:
        doc_id = record.doc_id
        if record.old_doc is not None and not self.doc_store.exists(doc_id):
            self.doc_store.insert(record.old_doc, doc_id)
            self.index_manager.on_document_insert(doc_id, record.old_doc)
