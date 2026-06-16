import os
import json
from typing import Dict, List, Set, Tuple, Optional

from docdb.wal.wal import WAL, WALRecord, WALEntryType
from docdb.storage.document_store import DocumentStore
from docdb.index.index_manager import IndexManager
from docdb.utils import get_field_value


class RecoveryManager:
    def __init__(self, data_dir: str, wal: WAL,
                 document_store: DocumentStore,
                 index_manager: IndexManager):
        self.data_dir = data_dir
        self._wal = wal
        self._document_store = document_store
        self._index_manager = index_manager
        self._checkpoint_file = os.path.join(data_dir, "checkpoint.json")
        self._last_checkpoint_lsn = 0

    def load_checkpoint(self) -> int:
        if not os.path.exists(self._checkpoint_file):
            return 0

        try:
            with open(self._checkpoint_file, "r", encoding="utf-8") as f:
                data = json.load(f)
                self._last_checkpoint_lsn = data.get("checkpoint_lsn", 0)
                return self._last_checkpoint_lsn
        except (json.JSONDecodeError, IOError):
            return 0

    def save_checkpoint(self, lsn: int) -> None:
        self._last_checkpoint_lsn = lsn
        data = {
            "checkpoint_lsn": lsn
        }
        with open(self._checkpoint_file, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)

    def recover(self) -> Tuple[int, int]:
        checkpoint_lsn = self.load_checkpoint()

        committed_txns: Set[int] = set()
        aborted_txns: Set[int] = set()
        all_txns: Dict[int, List[WALRecord]] = {}

        for record in self._wal.iterate_records(start_lsn=checkpoint_lsn):
            if record.txn_id not in all_txns:
                all_txns[record.txn_id] = []
            all_txns[record.txn_id].append(record)

            if record.entry_type == WALEntryType.COMMIT:
                committed_txns.add(record.txn_id)
            elif record.entry_type == WALEntryType.ROLLBACK:
                aborted_txns.add(record.txn_id)

        active_txns = set(all_txns.keys()) - committed_txns - aborted_txns
        active_txns.discard(0)

        redo_count = self._redo_operations(committed_txns, all_txns)
        undo_count = self._undo_operations(active_txns, all_txns)

        self._document_store.flush()
        self._index_manager.flush()

        if committed_txns or active_txns:
            self._rebuild_all_indexes()

        total_recovered = len(committed_txns) + len(active_txns)
        return redo_count, undo_count

    def _redo_operations(self, committed_txns: Set[int],
                         all_txns: Dict[int, List[WALRecord]]) -> int:
        count = 0

        for txn_id in committed_txns:
            records = all_txns.get(txn_id, [])
            for record in records:
                if record.entry_type == WALEntryType.INSERT:
                    self._redo_insert(record)
                    count += 1
                elif record.entry_type == WALEntryType.UPDATE:
                    self._redo_update(record)
                    count += 1
                elif record.entry_type == WALEntryType.DELETE:
                    self._redo_delete(record)
                    count += 1
                elif record.entry_type == WALEntryType.INDEX_INSERT:
                    self._redo_index_insert(record)
                elif record.entry_type == WALEntryType.INDEX_DELETE:
                    self._redo_index_delete(record)

        return count

    def _undo_operations(self, active_txns: Set[int],
                         all_txns: Dict[int, List[WALRecord]]) -> int:
        count = 0

        for txn_id in active_txns:
            records = all_txns.get(txn_id, [])
            for record in reversed(records):
                if record.entry_type == WALEntryType.INSERT:
                    self._undo_insert(record)
                    count += 1
                elif record.entry_type == WALEntryType.UPDATE:
                    self._undo_update(record)
                    count += 1
                elif record.entry_type == WALEntryType.DELETE:
                    self._undo_delete(record)
                    count += 1
                elif record.entry_type == WALEntryType.INDEX_INSERT:
                    self._undo_index_insert(record)
                elif record.entry_type == WALEntryType.INDEX_DELETE:
                    self._undo_index_delete(record)

        return count

    def _redo_insert(self, record: WALRecord) -> None:
        doc_id = record.data.get("doc_id")
        doc = record.data.get("document")
        if doc_id and doc:
            if not self._document_store.exists(doc_id):
                self._document_store.insert(doc, doc_id)
            else:
                self._document_store.update(doc_id, doc)

    def _redo_update(self, record: WALRecord) -> None:
        doc_id = record.data.get("doc_id")
        new_doc = record.data.get("new_document")
        if doc_id and new_doc:
            if self._document_store.exists(doc_id):
                self._document_store.update(doc_id, new_doc)
            else:
                self._document_store.insert(new_doc, doc_id)

    def _redo_delete(self, record: WALRecord) -> None:
        doc_id = record.data.get("doc_id")
        if doc_id and self._document_store.exists(doc_id):
            self._document_store.delete(doc_id)

    def _redo_index_insert(self, record: WALRecord) -> None:
        index_name = record.data.get("index_name")
        key = record.data.get("key")
        doc_id = record.data.get("doc_id")
        if index_name and key is not None and doc_id:
            if self._index_manager.has_index(index_name):
                existing = self._index_manager.search_index(index_name, key)
                if existing is None or doc_id not in existing:
                    pass

    def _redo_index_delete(self, record: WALRecord) -> None:
        index_name = record.data.get("index_name")
        key = record.data.get("key")
        doc_id = record.data.get("doc_id")
        if index_name and key is not None and doc_id:
            pass

    def _undo_insert(self, record: WALRecord) -> None:
        doc_id = record.data.get("doc_id")
        if doc_id and self._document_store.exists(doc_id):
            doc = self._document_store.get(doc_id)
            if doc:
                self._index_manager.on_document_delete(doc_id, doc)
            self._document_store.delete(doc_id)

    def _undo_update(self, record: WALRecord) -> None:
        doc_id = record.data.get("doc_id")
        old_doc = record.data.get("old_document")
        if doc_id and old_doc is not None:
            if self._document_store.exists(doc_id):
                current_doc = self._document_store.get(doc_id)
                if current_doc:
                    self._index_manager.on_document_delete(doc_id, current_doc)
                self._document_store.update(doc_id, old_doc)
                self._index_manager.on_document_insert(doc_id, old_doc)

    def _undo_delete(self, record: WALRecord) -> None:
        doc_id = record.data.get("doc_id")
        doc = record.data.get("document")
        if doc_id and doc and not self._document_store.exists(doc_id):
            self._document_store.insert(doc, doc_id)
            self._index_manager.on_document_insert(doc_id, doc)

    def _undo_index_insert(self, record: WALRecord) -> None:
        index_name = record.data.get("index_name")
        key = record.data.get("key")
        doc_id = record.data.get("doc_id")
        if index_name and key is not None and doc_id:
            if self._index_manager.has_index(index_name):
                pass

    def _undo_index_delete(self, record: WALRecord) -> None:
        index_name = record.data.get("index_name")
        key = record.data.get("key")
        doc_id = record.data.get("doc_id")
        if index_name and key is not None and doc_id:
            pass

    def _rebuild_all_indexes(self) -> None:
        index_names = self._index_manager.get_index_names()
        for index_name in index_names:
            field_path = self._index_manager.get_index_field(index_name)
            if field_path:
                self._rebuild_index(index_name, field_path)

    def _rebuild_index(self, index_name: str, field_path: str) -> None:
        all_docs = list(self._document_store.scan_all())

        from docdb.index.btree import BTree
        new_btree = BTree()

        for doc_id, doc in all_docs:
            value = get_field_value(doc, field_path)
            if value is not None:
                new_btree.insert(value, doc_id)

        self._index_manager._indexes[index_name] = new_btree

    def validate_consistency(self) -> List[str]:
        issues = []

        for index_name in self._index_manager.get_index_names():
            field_path = self._index_manager.get_index_field(index_name)
            if not field_path:
                continue

            referenced_docs = set()
            index_keys = self._index_manager.range_search_index(
                index_name, None, None
            )
            if index_keys:
                pass

            all_keys = []
            btree = self._index_manager._indexes.get(index_name)
            if btree:
                for key, doc_id in btree.scan():
                    all_keys.append((key, doc_id))
                    referenced_docs.add(doc_id)

            for key, doc_id in all_keys:
                if not self._document_store.exists(doc_id):
                    issues.append(
                        f"Dangling reference: index '{index_name}' key={key} "
                        f"points to non-existent document '{doc_id}'"
                    )

        return issues

    def create_checkpoint(self) -> int:
        self._document_store.flush()
        self._index_manager.flush()

        current_lsn = self._wal.get_last_lsn()
        self.save_checkpoint(current_lsn)

        self._wal.log_checkpoint()

        return current_lsn
