import os
import struct
import json
from typing import Dict, List, Optional, Tuple, Any

from docdb.index.btree import BTree, BTreeNode
from docdb.utils import get_field_value, compare_values

INDEX_META_FILE = "index_meta.json"
INDEX_DATA_EXT = ".idx"


class IndexManager:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self._indexes: Dict[str, BTree] = {}
        self._index_fields: Dict[str, str] = {}
        self._loaded = False

    def open(self) -> None:
        os.makedirs(self.data_dir, exist_ok=True)
        self._load_meta()
        self._load_all_indexes()
        self._loaded = True

    def close(self) -> None:
        self._save_meta()
        self._save_all_indexes()
        self._loaded = False

    def _load_meta(self) -> None:
        meta_path = os.path.join(self.data_dir, INDEX_META_FILE)
        if not os.path.exists(meta_path):
            return

        with open(meta_path, "r", encoding="utf-8") as f:
            meta = json.load(f)

        for name, field_path in meta.get("indexes", {}).items():
            self._index_fields[name] = field_path
            self._indexes[name] = BTree()

    def _save_meta(self) -> None:
        meta_path = os.path.join(self.data_dir, INDEX_META_FILE)
        meta = {
            "indexes": self._index_fields
        }
        with open(meta_path, "w", encoding="utf-8") as f:
            json.dump(meta, f, indent=2, ensure_ascii=False)

    def _load_all_indexes(self) -> None:
        for name in self._index_fields.keys():
            self._load_index(name)

    def _load_index(self, name: str) -> None:
        idx_path = os.path.join(self.data_dir, f"{name}{INDEX_DATA_EXT}")
        if not os.path.exists(idx_path):
            return

        btree = self._indexes.get(name, BTree())

        with open(idx_path, "rb") as f:
            magic = f.read(4)
            if magic != b"\x49\x44\x58\x30":
                return

            entry_count = struct.unpack("<I", f.read(4))[0]

            for _ in range(entry_count):
                key_len = struct.unpack("<H", f.read(2))[0]
                key_bytes = f.read(key_len)
                key = json.loads(key_bytes.decode("utf-8"))

                doc_id_count = struct.unpack("<H", f.read(2))[0]
                for _ in range(doc_id_count):
                    doc_id_len = struct.unpack("<B", f.read(1))[0]
                    doc_id = f.read(doc_id_len).decode("utf-8")
                    btree.insert(key, doc_id)

        self._indexes[name] = btree

    def _save_all_indexes(self) -> None:
        for name in self._indexes.keys():
            self._save_index(name)

    def _save_index(self, name: str) -> None:
        btree = self._indexes.get(name)
        if btree is None:
            return

        idx_path = os.path.join(self.data_dir, f"{name}{INDEX_DATA_EXT}")

        with open(idx_path, "wb") as f:
            f.write(b"\x49\x44\x58\x30")

            entries = []
            current_key = None
            current_values = []

            for key, value in btree.scan():
                if current_key is not None and compare_values(key, current_key) != 0:
                    entries.append((current_key, current_values))
                    current_values = []
                current_key = key
                current_values.append(value)

            if current_key is not None:
                entries.append((current_key, current_values))

            f.write(struct.pack("<I", len(entries)))

            for key, doc_ids in entries:
                key_bytes = json.dumps(key, ensure_ascii=False).encode("utf-8")
                f.write(struct.pack("<H", len(key_bytes)))
                f.write(key_bytes)

                f.write(struct.pack("<H", len(doc_ids)))
                for doc_id in doc_ids:
                    doc_id_bytes = doc_id.encode("utf-8")
                    f.write(struct.pack("<B", len(doc_id_bytes)))
                    f.write(doc_id_bytes)

    def create_index(self, name: str, field_path: str, documents=None) -> None:
        if name in self._indexes:
            return

        btree = BTree()
        self._indexes[name] = btree
        self._index_fields[name] = field_path

        if documents:
            for doc_id, doc in documents:
                value = get_field_value(doc, field_path)
                if value is not None:
                    btree.insert(value, doc_id)

        self._save_meta()
        self._save_index(name)

    def drop_index(self, name: str) -> None:
        if name not in self._indexes:
            return

        del self._indexes[name]
        del self._index_fields[name]

        idx_path = os.path.join(self.data_dir, f"{name}{INDEX_DATA_EXT}")
        if os.path.exists(idx_path):
            os.remove(idx_path)

        self._save_meta()

    def on_document_insert(self, doc_id: str, doc: dict) -> None:
        for name, field_path in self._index_fields.items():
            value = get_field_value(doc, field_path)
            if value is not None:
                self._indexes[name].insert(value, doc_id)

    def on_document_update(self, doc_id: str, old_doc: dict, new_doc: dict) -> None:
        for name, field_path in self._index_fields.items():
            old_value = get_field_value(old_doc, field_path)
            new_value = get_field_value(new_doc, field_path)

            if compare_values(old_value, new_value) == 0:
                continue

            btree = self._indexes[name]

            if old_value is not None:
                btree.remove(old_value, doc_id)

            if new_value is not None:
                btree.insert(new_value, doc_id)

    def on_document_delete(self, doc_id: str, doc: dict) -> None:
        for name, field_path in self._index_fields.items():
            value = get_field_value(doc, field_path)
            if value is not None:
                self._indexes[name].remove(value, doc_id)

    def search_index(self, index_name: str, key) -> Optional[List[str]]:
        if index_name not in self._indexes:
            return None
        return self._indexes[index_name].search(key)

    def range_search_index(self, index_name: str, start_key, end_key,
                           include_start: bool = True,
                           include_end: bool = True) -> Optional[List[str]]:
        if index_name not in self._indexes:
            return None
        return self._indexes[index_name].range_search(
            start_key, end_key, include_start, include_end
        )

    def get_index_names(self) -> List[str]:
        return list(self._indexes.keys())

    def get_index_field(self, index_name: str) -> Optional[str]:
        return self._index_fields.get(index_name)

    def has_index(self, name: str) -> bool:
        return name in self._indexes

    def index_size(self, name: str) -> int:
        if name not in self._indexes:
            return 0
        return self._indexes[name].size()

    def flush(self) -> None:
        self._save_meta()
        self._save_all_indexes()
