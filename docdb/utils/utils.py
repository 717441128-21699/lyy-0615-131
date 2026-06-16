import json
import uuid
import struct

PAGE_SIZE = 4096


def generate_id() -> str:
    return str(uuid.uuid4())


def encode_json(data: dict) -> bytes:
    return json.dumps(data, ensure_ascii=False, sort_keys=True).encode("utf-8")


def decode_json(data: bytes) -> dict:
    return json.loads(data.decode("utf-8"))


def get_field_value(doc: dict, field_path: str):
    parts = field_path.split(".")
    value = doc
    for part in parts:
        if isinstance(value, dict) and part in value:
            value = value[part]
        else:
            return None
    return value


def set_field_value(doc: dict, field_path: str, value) -> None:
    parts = field_path.split(".")
    current = doc
    for part in parts[:-1]:
        if part not in current or not isinstance(current[part], dict):
            current[part] = {}
        current = current[part]
    current[parts[-1]] = value


def compare_values(a, b) -> int:
    if a is None and b is None:
        return 0
    if a is None:
        return -1
    if b is None:
        return 1
    if type(a) != type(b):
        a_str = str(a)
        b_str = str(b)
        if a_str < b_str:
            return -1
        elif a_str > b_str:
            return 1
        return 0
    if a < b:
        return -1
    elif a > b:
        return 1
    return 0


def crc32(data: bytes) -> int:
    crc = 0xFFFFFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            if crc & 1:
                crc = (crc >> 1) ^ 0xEDB88320
            else:
                crc >>= 1
    return crc ^ 0xFFFFFFFF
