import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from docdb import DocDB
import shutil

if os.path.exists('./test_debug2'):
    shutil.rmtree('./test_debug2')

db = DocDB('./test_debug2')
db.open()

users = db.get_collection('users')

users.insert_one({'name': 'User0', 'age': 20})

col = db._get_collection_internal('users')

from docdb.transaction.lock_manager import LockType

txn = col.txn_manager.begin_transaction()
print('Txn ID:', txn.txn_id)

doc_before = col.doc_store.get(list(col.doc_store._doc_lookup.keys())[0])
print('Doc before:', doc_before)

result = col.update_one({'name': 'User0'}, {'$set': {'age': 99}}, txn)
print('Update result:', result)

doc_after = col.doc_store.get(list(col.doc_store._doc_lookup.keys())[0])
print('Doc after (from store):', doc_after)

write = txn.get_write(list(col.doc_store._doc_lookup.keys())[0])
print('Txn write set:', write)

col.txn_manager.commit_transaction(txn.txn_id)

doc_final = col.doc_store.get(list(col.doc_store._doc_lookup.keys())[0])
print('Doc final (after commit):', doc_final)

db.close()
