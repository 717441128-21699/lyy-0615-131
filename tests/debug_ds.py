import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from docdb.storage.document_store import DocumentStore
import shutil

if os.path.exists('./test_ds'):
    shutil.rmtree('./test_ds')

ds = DocumentStore('./test_ds')
ds.open()

doc_id = ds.insert({'name': 'User0', 'age': 20})
print('After insert:', ds.get(doc_id))
print('Exists:', ds.exists(doc_id))

result = ds.update(doc_id, {'name': 'User0', 'age': 99, '_id': doc_id})
print('Update result:', result)
print('After update:', ds.get(doc_id))

ds.close()

ds2 = DocumentStore('./test_ds')
ds2.open()
print('After reopen:', ds2.get(doc_id))
ds2.close()
