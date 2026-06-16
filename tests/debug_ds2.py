import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from docdb.storage.document_store import DocumentStore, DOC_MAGIC, DOC_HEADER_SIZE
import struct
import shutil

if os.path.exists('./test_ds2'):
    shutil.rmtree('./test_ds2')

ds = DocumentStore('./test_ds2')
ds.open()

doc_id = ds.insert({'name': 'User0', 'age': 20})
print('After insert:')
print('  doc:', ds.get(doc_id))
offset, size = ds._doc_lookup[doc_id]
print('  offset:', offset, 'size:', size)

ds._data_fp.seek(offset)
raw = ds._data_fp.read(size)
print('  raw magic:', raw[:4])
print('  raw data_len:', struct.unpack("<I", raw[4:8])[0])
print('  raw data:', raw[8:])

new_doc = {'_id': doc_id, 'name': 'User0', 'age': 99}
result = ds.update(doc_id, new_doc)
print('\nAfter update:')
print('  result:', result)
print('  doc:', ds.get(doc_id))

offset2, size2 = ds._doc_lookup[doc_id]
print('  offset:', offset2, 'size:', size2)

ds._data_fp.seek(offset2)
raw2 = ds._data_fp.read(size2)
print('  raw magic:', raw2[:4])
print('  raw data_len:', struct.unpack("<I", raw2[4:8])[0])
print('  raw data:', raw2[8:])

ds.close()
