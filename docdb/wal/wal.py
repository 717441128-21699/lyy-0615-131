import os
import struct
import json
from enum import IntEnum
from typing import List, Optional, Dict, Any
from docdb.utils.utils import crc32

WAL_MAGIC = b"\x57\x41\x4C\x30"
WAL_HEADER_SIZE = 12
WAL_ENTRY_HEADER_SIZE = 28


class WALEntryType(IntEnum):
    BEGIN = 1
    COMMIT = 2
    ROLLBACK = 3
    INSERT = 10
    UPDATE = 11
    DELETE = 12
    INDEX_INSERT = 20
    INDEX_DELETE = 21
    CHECKPOINT = 30


class WALRecord:
    def __init__(self, lsn: int, txn_id: int, entry_type: WALEntryType,
                 data: Dict[str, Any] = None):
        self.lsn = lsn
        self.txn_id = txn_id
        self.entry_type = entry_type
        self.data = data or {}
        self.prev_lsn = 0

    def __repr__(self):
        return f"WALRecord(lsn={self.lsn}, txn={self.txn_id}, type={self.entry_type.name})"


class WAL:
    def __init__(self, data_dir: str, max_log_size: int = 1024 * 1024 * 64):
        self.data_dir = data_dir
        self.wal_file = os.path.join(data_dir, "wal.log")
        self.max_log_size = max_log_size
        self._fp = None
        self._lsn_counter = 0
        self._txn_lsns: Dict[int, List[int]] = {}
        self._last_lsn = 0
        self._loaded = False

    def open(self) -> None:
        os.makedirs(self.data_dir, exist_ok=True)
        if not os.path.exists(self.wal_file):
            open(self.wal_file, "wb").close()
        self._fp = open(self.wal_file, "r+b")
        self._loaded = True

        if os.path.getsize(self.wal_file) == 0:
            self._write_header()
        else:
            self._validate_header()
            self._recover_lsn_counter()

    def close(self) -> None:
        if self._fp:
            self._fp.flush()
            self._fp.close()
        self._loaded = False

    def _write_header(self) -> None:
        self._fp.seek(0)
        header = WAL_MAGIC + struct.pack("<Q", 0)
        self._fp.write(header)
        self._fp.flush()

    def _validate_header(self) -> None:
        self._fp.seek(0)
        magic = self._fp.read(4)
        if magic != WAL_MAGIC:
            raise ValueError("Invalid WAL file format")

    def _recover_lsn_counter(self) -> None:
        max_lsn = 0
        self._fp.seek(WAL_HEADER_SIZE)

        while True:
            entry_start = self._fp.tell()
            header = self._fp.read(WAL_ENTRY_HEADER_SIZE)
            if len(header) < WAL_ENTRY_HEADER_SIZE:
                break

            entry_magic = header[:4]
            if entry_magic != b"\x45\x4E\x54\x52":
                break

            lsn = struct.unpack("<Q", header[4:12])[0]
            data_len = struct.unpack("<I", header[12:16])[0]
            crc = struct.unpack("<I", header[16:20])[0]

            data_bytes = self._fp.read(data_len)
            if len(data_bytes) < data_len:
                break

            calc_crc = crc32(header[:16] + data_bytes)
            if calc_crc != crc:
                break

            if lsn > max_lsn:
                max_lsn = lsn

            self._fp.seek(entry_start + WAL_ENTRY_HEADER_SIZE + data_len)

        self._lsn_counter = max_lsn
        self._last_lsn = max_lsn

    def _next_lsn(self) -> int:
        self._lsn_counter += 1
        return self._lsn_counter

    def append_record(self, txn_id: int, entry_type: WALEntryType,
                     data: Dict[str, Any] = None) -> int:
        lsn = self._next_lsn()
        record = WALRecord(lsn, txn_id, entry_type, data or {})

        prev_lsn = 0
        if txn_id in self._txn_lsns and self._txn_lsns[txn_id]:
            prev_lsn = self._txn_lsns[txn_id][-1]

        record.prev_lsn = prev_lsn

        record_data = {
            "prev_lsn": prev_lsn,
            "data": record.data
        }
        data_bytes = json.dumps(record_data, ensure_ascii=False, sort_keys=True).encode("utf-8")

        entry_header = b"\x45\x4E\x54\x52"
        entry_header += struct.pack("<Q", lsn)
        entry_header += struct.pack("<I", len(data_bytes))
        entry_header += struct.pack("<I", txn_id & 0xFFFFFFFF)
        entry_header += struct.pack("<B", int(entry_type))

        crc = crc32(entry_header + data_bytes)
        entry_header += struct.pack("<I", crc)

        self._fp.seek(0, 2)
        self._fp.write(entry_header)
        self._fp.write(data_bytes)
        self._fp.flush()

        if txn_id not in self._txn_lsns:
            self._txn_lsns[txn_id] = []
        self._txn_lsns[txn_id].append(lsn)

        self._last_lsn = lsn
        return lsn

    def begin_transaction(self, txn_id: int) -> int:
        return self.append_record(txn_id, WALEntryType.BEGIN)

    def commit_transaction(self, txn_id: int) -> int:
        lsn = self.append_record(txn_id, WALEntryType.COMMIT)
        if txn_id in self._txn_lsns:
            del self._txn_lsns[txn_id]
        return lsn

    def rollback_transaction(self, txn_id: int) -> int:
        lsn = self.append_record(txn_id, WALEntryType.ROLLBACK)
        if txn_id in self._txn_lsns:
            del self._txn_lsns[txn_id]
        return lsn

    def log_insert(self, txn_id: int, doc_id: str, doc: dict) -> int:
        return self.append_record(txn_id, WALEntryType.INSERT, {
            "doc_id": doc_id,
            "document": doc
        })

    def log_update(self, txn_id: int, doc_id: str, old_doc: dict, new_doc: dict) -> int:
        return self.append_record(txn_id, WALEntryType.UPDATE, {
            "doc_id": doc_id,
            "old_document": old_doc,
            "new_document": new_doc
        })

    def log_delete(self, txn_id: int, doc_id: str, doc: dict) -> int:
        return self.append_record(txn_id, WALEntryType.DELETE, {
            "doc_id": doc_id,
            "document": doc
        })

    def log_index_insert(self, txn_id: int, index_name: str, key, doc_id: str) -> int:
        return self.append_record(txn_id, WALEntryType.INDEX_INSERT, {
            "index_name": index_name,
            "key": key,
            "doc_id": doc_id
        })

    def log_index_delete(self, txn_id: int, index_name: str, key, doc_id: str) -> int:
        return self.append_record(txn_id, WALEntryType.INDEX_DELETE, {
            "index_name": index_name,
            "key": key,
            "doc_id": doc_id
        })

    def log_checkpoint(self) -> int:
        self.append_record(0, WALEntryType.CHECKPOINT, {
            "timestamp": 0
        })
        return self._last_lsn

    def get_last_lsn(self) -> int:
        return self._last_lsn

    def iterate_records(self, start_lsn: int = 0):
        self._fp.seek(WAL_HEADER_SIZE)

        while True:
            entry_start = self._fp.tell()
            header = self._fp.read(WAL_ENTRY_HEADER_SIZE)
            if len(header) < WAL_ENTRY_HEADER_SIZE:
                break

            entry_magic = header[:4]
            if entry_magic != b"\x45\x4E\x54\x52":
                break

            lsn = struct.unpack("<Q", header[4:12])[0]
            data_len = struct.unpack("<I", header[12:16])[0]
            txn_id = struct.unpack("<I", header[16:20])[0]
            entry_type = WALEntryType(header[20])
            crc = struct.unpack("<I", header[21:25])[0]

            data_bytes = self._fp.read(data_len)
            if len(data_bytes) < data_len:
                break

            calc_crc = crc32(header[:21] + data_bytes)
            if calc_crc != crc:
                break

            if lsn < start_lsn:
                continue

            record_data = json.loads(data_bytes.decode("utf-8"))
            record = WALRecord(lsn, txn_id, entry_type, record_data.get("data", {}))
            record.prev_lsn = record_data.get("prev_lsn", 0)

            yield record

    def get_txn_records(self, txn_id: int) -> List[WALRecord]:
        records = []
        for record in self.iterate_records():
            if record.txn_id == txn_id:
                records.append(record)
        return records

    def truncate_after(self, lsn: int) -> None:
        pass

    def flush(self) -> None:
        if self._fp:
            self._fp.flush()

    def needs_checkpoint_truncate(self) -> None:
        pass
