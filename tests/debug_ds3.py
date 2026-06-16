import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from docdb.storage.document_store import DocumentStore, DOC_MAGIC, DOC_HEADER_SIZE
from docdb.utils import encode_json
import struct
import shutil

if os.path.exists('./test_ds3'):
    shutil.rmtree('./test_ds3')

ds = DocumentStore('./test_ds3')
ds.open()

doc_id = ds.insert({'name': 'User0', 'age': 20})
print('After insert:')
print('  doc:', ds.get(doc_id))

offset, size = ds._doc_lookup[doc_id]
print('  offset:', offset, 'size:', size)

new_doc = {'_id': doc_id, 'name': 'User0', 'age': 99}
print('\nNew doc to update:', new_doc)
new_data = encode_json(new_doc)
print('New data len:', len(new_data))
print('New data:', new_data)

old_size = size
print('Old total size:', old_size)
print('New total size:', DOC_HEADER_SIZE + len(new_data))

print('\nManually writing...')
ds._data_fp.seek(offset)
record = DOC_MAGIC + struct.pack("<I", len(new_data)) + new_data
print('Record to write:', record)
ds._data_fp.write(record)
ds._data_fp.flush()

ds._data_fp.seek(offset)
raw_after = ds._data_fp.read(old_size)
print('Raw after manual write:', raw_after)

print('\nGet after manual write:', ds.get(doc_id))

ds.close()
