import os
import struct
from typing import Optional, Dict, Tuple, List

from docdb.utils import encode_json, decode_json, generate_id

DOC_MAGIC = b"\xD0\xC1\xD0\xC2"
DOC_HEADER_SIZE = 8


class DocumentStore:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self.data_file = os.path.join(data_dir, "documents.dat")
        self.index_file = os.path.join(data_dir, "doc_index.dat")
        self._doc_lookup: Dict[str, Tuple[int, int]] = {}
        self._free_list: List[Tuple[int, int]] = []
        self._data_fp = None
        self._index_fp = None
        self._loaded = False

    def open(self) -> None:
        os.makedirs(self.data_dir, exist_ok=True)
        if not os.path.exists(self.data_file):
            open(self.data_file, "wb").close()
        if not os.path.exists(self.index_file):
            open(self.index_file, "wb").close()
        self._data_fp = open(self.data_file, "r+b")
        self._index_fp = open(self.index_file, "r+b")
        self._load_index()
        self._loaded = True

    def close(self) -> None:
        if self._data_fp:
            self._data_fp.flush()
            self._data_fp.close()
        if self._index_fp:
            self._index_fp.flush()
            self._index_fp.close()
        self._loaded = False

    def _load_index(self) -> None:
        self._doc_lookup.clear()
        self._free_list.clear()

        if os.path.getsize(self.index_file) == 0:
            return

        self._index_fp.seek(0)
        while True:
            header = self._index_fp.read(1)
            if not header:
                break
            entry_type = header[0]

            if entry_type == 0:
                id_len_data = self._index_fp.read(2)
                if len(id_len_data) < 2:
                    break
                id_len = struct.unpack("<H", id_len_data)[0]
                doc_id = self._index_fp.read(id_len).decode("utf-8")
                offset_data = self._index_fp.read(8)
                size_data = self._index_fp.read(4)
                if len(offset_data) < 8 or len(size_data) < 4:
                    break
                offset = struct.unpack("<Q", offset_data)[0]
                size = struct.unpack("<I", size_data)[0]
                self._doc_lookup[doc_id] = (offset, size)
            elif entry_type == 1:
                offset_data = self._index_fp.read(8)
                size_data = self._index_fp.read(4)
                if len(offset_data) < 8 or len(size_data) < 4:
                    break
                offset = struct.unpack("<Q", offset_data)[0]
                size = struct.unpack("<I", size_data)[0]
                self._free_list.append((offset, size))

    def _append_index_entry(self, entry_type: int, doc_id: str = None,
                            offset: int = 0, size: int = 0) -> None:
        self._index_fp.seek(0, 2)
        if entry_type == 0:
            id_bytes = doc_id.encode("utf-8")
            entry = bytes([entry_type])
            entry += struct.pack("<H", len(id_bytes))
            entry += id_bytes
            entry += struct.pack("<Q", offset)
            entry += struct.pack("<I", size)
        else:
            entry = bytes([entry_type])
            entry += struct.pack("<Q", offset)
            entry += struct.pack("<I", size)
        self._index_fp.write(entry)

    def _allocate_space(self, needed_size: int) -> int:
        for i, (offset, size) in enumerate(self._free_list):
            if size >= needed_size:
                self._free_list.pop(i)
                self._append_index_entry(1, offset=offset, size=size)
                if size > needed_size + 16:
                    remaining_offset = offset + needed_size
                    remaining_size = size - needed_size
                    self._free_list.append((remaining_offset, remaining_size))
                    self._append_index_entry(1, offset=remaining_offset, size=remaining_size)
                return offset

        self._data_fp.seek(0, 2)
        offset = self._data_fp.tell()
        return offset

    def insert(self, doc: dict, doc_id: str = None) -> str:
        if doc_id is None:
            doc_id = generate_id()

        if "_id" not in doc:
            doc["_id"] = doc_id
        else:
            doc_id = doc["_id"]

        data = encode_json(doc)
        total_size = DOC_HEADER_SIZE + len(data)

        offset = self._allocate_space(total_size)
        self._data_fp.seek(offset)

        record = DOC_MAGIC + struct.pack("<I", len(data)) + data
        self._data_fp.write(record)
        self._data_fp.flush()

        self._doc_lookup[doc_id] = (offset, total_size)
        self._append_index_entry(0, doc_id=doc_id, offset=offset, size=total_size)
        self._index_fp.flush()

        return doc_id

    def get(self, doc_id: str) -> Optional[dict]:
        if doc_id not in self._doc_lookup:
            return None

        offset, size = self._doc_lookup[doc_id]
        self._data_fp.seek(offset)

        header = self._data_fp.read(DOC_HEADER_SIZE)
        if len(header) < DOC_HEADER_SIZE or header[:4] != DOC_MAGIC:
            return None

        data_len = struct.unpack("<I", header[4:8])[0]
        data = self._data_fp.read(data_len)

        if len(data) < data_len:
            return None

        return decode_json(data)

    def update(self, doc_id: str, doc: dict) -> bool:
        if doc_id not in self._doc_lookup:
            return False

        old_offset, old_size = self._doc_lookup[doc_id]

        doc["_id"] = doc_id
        data = encode_json(doc)
        total_size = DOC_HEADER_SIZE + len(data)

        if total_size <= old_size:
            self._data_fp.seek(old_offset)
            record = DOC_MAGIC + struct.pack("<I", len(data)) + data
            self._data_fp.write(record)
            self._data_fp.flush()
            return True

        self._free_list.append((old_offset, old_size))
        self._append_index_entry(1, offset=old_offset, size=old_size)

        new_offset = self._allocate_space(total_size)
        self._data_fp.seek(new_offset)
        record = DOC_MAGIC + struct.pack("<I", len(data)) + data
        self._data_fp.write(record)
        self._data_fp.flush()

        self._doc_lookup[doc_id] = (new_offset, total_size)
        self._append_index_entry(0, doc_id=doc_id, offset=new_offset, size=total_size)
        self._index_fp.flush()

        return True

    def delete(self, doc_id: str) -> bool:
        if doc_id not in self._doc_lookup:
            return False

        offset, size = self._doc_lookup.pop(doc_id)
        self._free_list.append((offset, size))
        self._append_index_entry(1, offset=offset, size=size)
        self._index_fp.flush()

        return True

    def scan_all(self):
        for doc_id in list(self._doc_lookup.keys()):
            doc = self.get(doc_id)
            if doc is not None:
                yield doc_id, doc

    def exists(self, doc_id: str) -> bool:
        return doc_id in self._doc_lookup

    def count(self) -> int:
        return len(self._doc_lookup)

    def get_doc_ids(self) -> List[str]:
        return list(self._doc_lookup.keys())

    def flush(self) -> None:
        if self._data_fp:
            self._data_fp.flush()
        if self._index_fp:
            self._index_fp.flush()
