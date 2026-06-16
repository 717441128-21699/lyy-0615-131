import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from docdb import DocDB
import shutil

if os.path.exists('./test_debug'):
    shutil.rmtree('./test_debug')

db = DocDB('./test_debug')
db.open()

users = db.get_collection('users')

users.insert_one({'name': 'User0', 'age': 20})
print('After insert:', users.find_one({'name': 'User0'}))

updated = users.update_one({'name': 'User0'}, {'$set': {'age': 99}})
print('Update count:', updated)
print('After update:', users.find_one({'name': 'User0'}))

doc = users.find_one({'name': 'User0'})
if doc:
    doc_id = doc['_id']
    print('Doc ID:', doc_id)
    print('Find by ID:', users.find_by_id(doc_id))

col = db._get_collection_internal('users')
print('Doc store count:', col.doc_store.count())

db.close()
