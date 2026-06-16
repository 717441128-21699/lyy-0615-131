import sys
import os
import shutil
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from docdb import DocDB


def test_basic_operations():
    print("=== Test 1: Basic Operations ===")

    if os.path.exists('./test_db_basic'):
        shutil.rmtree('./test_db_basic')

    db = DocDB('./test_db_basic')
    db.open()

    users = db.get_collection('users')

    id1 = users.insert_one({'name': 'Alice', 'age': 25, 'email': 'alice@example.com'})
    id2 = users.insert_one({'name': 'Bob', 'age': 30, 'email': 'bob@example.com'})
    id3 = users.insert_one({'name': 'Charlie', 'age': 35, 'email': 'charlie@example.com'})

    print(f"Inserted IDs: {id1}, {id2}, {id3}")
    assert users.count() == 3, f"Expected 3, got {users.count()}"
    print(f"Count: {users.count()}")

    doc = users.find_by_id(id1)
    assert doc is not None
    assert doc['name'] == 'Alice'
    print(f"Find by id: {doc['name']}")

    docs = users.find({'age': 25})
    assert len(docs) == 1
    assert docs[0]['name'] == 'Alice'
    print(f"Find age=25: {len(docs)} docs")

    db.close()
    print("Test 1 PASSED\n")


def test_index_and_query():
    print("=== Test 2: Index and Query ===")

    if os.path.exists('./test_db_index'):
        shutil.rmtree('./test_db_index')

    db = DocDB('./test_db_index')
    db.open()

    users = db.get_collection('users')

    users.create_index('idx_age', 'age')
    users.create_index('idx_name', 'name')

    for i in range(10):
        users.insert_one({'name': f'User{i}', 'age': 20 + i, 'email': f'user{i}@example.com'})

    print(f"Total users: {users.count()}")
    assert users.count() == 10

    result = users.find({'age': 25})
    assert len(result) == 1
    assert result[0]['name'] == 'User5'
    print(f"Find age=25: {len(result)} docs (name: {result[0]['name']})")

    explain = users.explain({'age': 25})
    print(f"Explain age=25: {explain}")
    assert explain['query_type'] == 'INDEX_SCAN', f"Expected INDEX_SCAN, got {explain['query_type']}"

    result = users.find({'age': {'$gte': 25, '$lt': 28}})
    print(f"Find age 25-27: {len(result)} docs")
    assert len(result) == 3
    for doc in result:
        print(f"  - {doc['name']}, age={doc['age']}")

    result = users.find({'name': 'User3'})
    assert len(result) == 1
    print(f"Find name=User3: {len(result)} docs")

    print(f"Indexes: {users.list_indexes()}")

    db.close()
    print("Test 2 PASSED\n")


def test_update_delete():
    print("=== Test 3: Update and Delete ===")

    if os.path.exists('./test_db_update'):
        shutil.rmtree('./test_db_update')

    db = DocDB('./test_db_update')
    db.open()

    users = db.get_collection('users')
    users.create_index('idx_age', 'age')

    for i in range(5):
        users.insert_one({'name': f'User{i}', 'age': 20 + i})

    print(f"Initial count: {users.count()}")

    updated = users.update_one({'name': 'User0'}, {'$set': {'age': 99}})
    assert updated == 1
    doc = users.find_one({'name': 'User0'})
    assert doc['age'] == 99
    print(f"Update User0 age to 99: done")

    result = users.find({'age': 99})
    assert len(result) == 1
    assert result[0]['name'] == 'User0'
    print(f"Find age=99 (via index): {len(result)} docs")

    updated = users.update_many({'age': {'$gte': 22}}, {'$set': {'status': 'old'}})
    print(f"Update many (age >= 22): {updated} docs")
    assert updated == 4

    result = users.find({'status': 'old'})
    assert len(result) == 4
    print(f"Find status=old: {len(result)} docs")

    deleted = users.delete_one({'name': 'User4'})
    assert deleted == 1
    assert users.count() == 4
    print(f"Delete User4: done, count={users.count()}")

    deleted = users.delete_many({'age': {'$lt': 23}})
    print(f"Delete many (age < 23): {deleted} docs")

    db.close()
    print("Test 3 PASSED\n")


def test_persistence():
    print("=== Test 4: Persistence ===")

    if os.path.exists('./test_db_persist'):
        shutil.rmtree('./test_db_persist')

    db = DocDB('./test_db_persist')
    db.open()

    users = db.get_collection('users')
    users.create_index('idx_age', 'age')

    for i in range(5):
        users.insert_one({'name': f'User{i}', 'age': 20 + i})

    print(f"Before close: {users.count()} docs")

    db.close()

    db2 = DocDB('./test_db_persist')
    db2.open()

    users2 = db2.get_collection('users')
    print(f"After reopen: {users2.count()} docs")
    assert users2.count() == 5

    result = users2.find({'age': 23})
    assert len(result) == 1
    assert result[0]['name'] == 'User3'
    print(f"Index query after reopen: works")

    db2.close()
    print("Test 4 PASSED\n")


def test_transaction():
    print("=== Test 5: Transactions ===")

    if os.path.exists('./test_db_txn'):
        shutil.rmtree('./test_db_txn')

    db = DocDB('./test_db_txn')
    db.open()

    users = db.get_collection('users')

    with db.transaction('users') as txn:
        col = db._get_collection_internal('users')
        col.insert_one({'name': 'TxnUser1', 'age': 30}, txn)
        col.insert_one({'name': 'TxnUser2', 'age': 31}, txn)

    print(f"After committed txn: {users.count()} docs")
    assert users.count() == 2

    try:
        with db.transaction('users') as txn:
            col = db._get_collection_internal('users')
            col.insert_one({'name': 'TxnUser3', 'age': 32}, txn)
            raise ValueError("Simulate error")
    except ValueError:
        pass

    print(f"After aborted txn: {users.count()} docs")
    assert users.count() == 2

    db.close()
    print("Test 5 PASSED\n")


def test_crash_recovery():
    print("=== Test 6: Crash Recovery ===")

    if os.path.exists('./test_db_recovery'):
        shutil.rmtree('./test_db_recovery')

    db = DocDB('./test_db_recovery')
    db.open()

    users = db.get_collection('users')
    users.create_index('idx_age', 'age')

    for i in range(5):
        users.insert_one({'name': f'User{i}', 'age': 20 + i})

    print(f"Before checkpoint: {users.count()} docs")

    db.checkpoint()

    users.insert_one({'name': 'User_after_cp', 'age': 99})
    print(f"After extra insert: {users.count()} docs")

    db.close()

    db2 = DocDB('./test_db_recovery')
    db2.open()

    users2 = db2.get_collection('users')
    print(f"After recovery: {users2.count()} docs")
    assert users2.count() == 6

    result = users2.find({'age': 99})
    assert len(result) == 1
    print(f"Index consistent after recovery: works")

    db2.close()
    print("Test 6 PASSED\n")


def test_atomic_update():
    print("=== Test 7: Atomic Single Document Update ===")

    if os.path.exists('./test_db_atomic'):
        shutil.rmtree('./test_db_atomic')

    db = DocDB('./test_db_atomic')
    db.open()

    users = db.get_collection('users')
    doc_id = users.insert_one({'name': 'Counter', 'value': 0})

    for i in range(10):
        doc = users.find_by_id(doc_id)
        users.update_by_id(doc_id, {'$set': {'value': doc['value'] + 1}})

    doc = users.find_by_id(doc_id)
    assert doc['value'] == 10
    print(f"Atomic increment result: {doc['value']}")

    db.close()
    print("Test 7 PASSED\n")


if __name__ == '__main__':
    test_basic_operations()
    test_index_and_query()
    test_update_delete()
    test_persistence()
    test_transaction()
    test_crash_recovery()
    test_atomic_update()
    print("=" * 50)
    print("ALL TESTS PASSED!")
