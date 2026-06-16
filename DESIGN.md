# ACID 文档数据库设计说明

## 项目概述

这是一个支持 ACID 特性的简单文档数据库实现，数据以 JSON 文档格式存储，支持二级索引、原子单文档更新和多文档事务。

### 项目结构

```
docdb/
├── __init__.py              # 模块入口
├── database.py              # 数据库 API 入口层（DocDB, Collection）
├── utils/
│   ├── __init__.py
│   └── utils.py             # 工具函数（ID生成、JSON编解码、字段操作、值比较）
├── storage/
│   ├── __init__.py
│   └── document_store.py    # 文档存储引擎（数据文件管理、增删改查）
├── index/
│   ├── __init__.py
│   ├── btree.py             # B 树数据结构实现
│   └── index_manager.py     # 索引管理器（多索引管理、持久化、同步维护）
├── wal/
│   ├── __init__.py
│   └── wal.py               # 预写日志（WAL）实现
├── transaction/
│   ├── __init__.py
│   ├── lock_manager.py      # 锁管理器（共享/排他锁、死锁避免）
│   ├── transaction.py       # 事务类（状态管理、Undo日志）
│   └── transaction_manager.py # 事务管理器（生命周期管理）
├── query/
│   ├── __init__.py
│   └── query_planner.py     # 查询优化器（索引选择、成本估算、查询执行）
└── recovery/
    ├── __init__.py
    └── recovery.py          # 崩溃恢复管理器（WAL回放、一致性校验）
```

---

## 核心模块详解

### 1. 文档存储引擎 (DocumentStore)

**位置**: [docdb/storage/document_store.py](file:///d:/trae-bz/TraeProjects/131/docdb/storage/document_store.py)

**功能**:
- 文档的增删改查
- 数据文件管理（documents.dat）
- 文档索引文件（doc_index.dat）- 记录 doc_id 到文件偏移的映射
- 空闲空间管理与复用

**设计要点**:
- 每个文档以 `[Magic: 4B][DataLen: 4B][JSON Data]` 格式存储
- 使用内存中的 `_doc_lookup` 字典维护 doc_id -> (offset, size) 映射
- 支持空闲空间列表（free list），删除文档空间可复用

---

## 重点问题解答

### 问题一：二级索引在文档更新时如何同步维护保持与数据一致？

#### 答：

本数据库采用 **"事务内同步更新 + WAL 日志保障"** 的策略来维护索引与数据的一致性。

#### 实现机制：

**1. 同步更新流程** (见 [index_manager.py](file:///d:/trae-bz/TraeProjects/131/docdb/index/index_manager.py))

索引管理器提供了三个关键方法，在文档 CRUD 时被调用：

- `on_document_insert(doc_id, doc)`: 文档插入时，遍历所有索引，提取索引字段值，插入到对应 B 树
- `on_document_update(doc_id, old_doc, new_doc)`: 文档更新时，对比新旧文档的索引字段值：
  - 如果值未变化：不操作
  - 如果值变化：先从旧值的索引中删除 doc_id，再插入到新值的索引中
  - 如果旧值不存在新值存在：直接插入
  - 如果旧值存在新值不存在：直接删除
- `on_document_delete(doc_id, doc)`: 文档删除时，遍历所有索引，从 B 树中移除对应条目

**2. 事务原子性保障**

在事务中，索引更新和数据更新是同一个事务操作的组成部分：

- 所有变更先写入 WAL（见下文 WAL 模块）
- 如果事务提交：数据和索引的变更都已在内存中生效，后续刷盘持久化
- 如果事务回滚：通过 Undo Log 反向撤销，同时撤销索引变更（见 [database.py](file:///d:/trae-bz/TraeProjects/131/docdb/database.py) 中的 `undo_transaction` 方法）

**3. 持久化一致性**

- 索引和数据分别有自己的持久化文件（`.idx` 和 `.dat`）
- 通过 WAL 的 REDO/UNDO 机制保证崩溃恢复后的一致性（详见问题四）

#### 代码位置参考：

```python
# 索引管理器中的文档更新处理
def on_document_update(self, doc_id: str, old_doc: dict, new_doc: dict) -> None:
    for name, field_path in self._index_fields.items():
        old_value = get_field_value(old_doc, field_path)
        new_value = get_field_value(new_doc, field_path)
        
        if compare_values(old_value, new_value) == 0:
            continue  # 值未变化，跳过
        
        btree = self._indexes[name]
        if old_value is not None:
            btree.remove(old_value, doc_id)  # 从旧索引值中删除
        if new_value is not None:
            btree.insert(new_value, doc_id)  # 插入到新索引值
```

---

### 问题二：一个查询如何决定用索引还是全扫描？

#### 答：

本数据库使用 **基于成本的查询优化器（Cost-Based Query Planner）** 来决定查询执行计划。

#### 实现机制：

**1. 查询优化器** (见 [query_planner.py](file:///d:/trae-bz/TraeProjects/131/docdb/query/query_planner.py))

查询优化器的 `plan_query` 方法执行以下步骤：

**步骤 1：识别可用索引**
- 遍历查询条件中的每个字段
- 检查该字段是否有对应的二级索引
- 如果有，则生成索引扫描计划

**步骤 2：估算各计划的成本**

成本模型包含以下参数：
- `FULL_SCAN_COST_PER_DOC = 1.0`：全表扫描每行的成本
- `INDEX_LOOKUP_COST = 5.0`：索引查找的固定成本（B 树搜索）
- `INDEX_RANGE_COST_PER_KEY = 0.5`：索引范围扫描每键的成本
- `DOCUMENT_READ_COST = 2.0`：读取实际文档的成本

**等值查询 (=$eq$) 的成本估算**：
```
成本 = INDEX_LOOKUP_COST + 预估匹配行数 × DOCUMENT_READ_COST
```
其中预估匹配行数基于索引选择性估算（唯一值约为 1 行）。

**范围查询的成本估算**：
```
成本 = INDEX_LOOKUP_COST + 预估匹配行数 × (INDEX_RANGE_COST_PER_KEY + DOCUMENT_READ_COST)
```
根据查询范围的选择性（双端约 10%，单端约 30%）估算匹配行数。

**步骤 3：选择最优计划**

比较所有候选计划（包括全表扫描）的成本，选择成本最低的执行计划。

**2. 查询执行**

根据选中的执行计划：
- `FULL_SCAN`：遍历所有文档，逐一过滤
- `INDEX_SCAN`：通过索引获取匹配的 doc_id 列表，再读取文档
- `INDEX_RANGE_SCAN`：通过索引范围扫描获取 doc_id，再读取文档

**3. EXPLAIN 功能**

可以通过 `explain()` 方法查看查询执行计划的详细信息，包括查询类型、使用的索引、预估成本等。

#### 示例：

```python
users.create_index('idx_age', 'age')

# 等值查询 - 使用索引
result = users.find({'age': 25})
explain = users.explain({'age': 25})
# => {'query_type': 'INDEX_SCAN', 'index_name': 'idx_age', 'estimated_cost': 7.0}

# 无索引字段 - 全表扫描
result = users.find({'email': 'test@example.com'})
explain = users.explain({'email': 'test@example.com'})
# => {'query_type': 'FULL_SCAN', 'estimated_cost': 10.0}
```

---

### 问题三：多文档事务如何加锁避免死锁？

#### 答：

本数据库采用 **Wait-Die 死锁避免策略** + **两阶段锁（2PL）** 的组合方案。

#### 实现机制：

**1. 锁类型** (见 [lock_manager.py](file:///d:/trae-bz/TraeProjects/131/docdb/transaction/lock_manager.py))

- **共享锁 (SHARED)**：读操作获取，多个事务可同时持有
- **排他锁 (EXCLUSIVE)**：写操作获取，只能有一个事务持有
- **锁升级**：持有共享锁的事务可升级为排他锁

**2. 两阶段锁协议 (2PL)**

事务的生命周期分为两个阶段：
- **增长阶段**：事务可以获取新的锁（共享或排他）
- **收缩阶段**：事务只能释放锁，不能再获取新锁

在本实现中，锁在事务提交或回滚时统一释放，符合 2PL 的严格实现。

**3. Wait-Die 死锁避免策略**

Wait-Die 是一种基于时间戳的非抢占式死锁避免算法：

- 每个事务在开始时分配一个全局唯一的时间戳（timestamp）
- 老事务（时间戳较小）可以等待年轻事务（时间戳较大）持有的锁
- 年轻事务请求老事务持有的锁时，**直接回滚（Die）**而不是等待

**算法规则**：
```
如果 请求者时间戳 < 持有者时间戳 (请求者更老)：
    等待 (Wait)
否则 (请求者更年轻)：
    回滚 (Die) - 抛出 DeadlockError
```

**4. 死锁避免的优势**

- **无需死锁检测**：避免了周期性死锁检测的开销
- **保证无死锁**：破坏了死锁的"循环等待"条件
- **公平性**：老事务优先级更高，不会出现饥饿
- **实现简单**：只需比较时间戳

**5. 锁粒度**

- 以文档为粒度加锁（资源 ID 格式：`doc:{doc_id}`）
- 读操作获取共享锁，写操作获取排他锁
- 支持锁升级（读升级为写）

#### 代码位置参考：

```python
# Wait-Die 策略实现
def _wait_die(self, requester_id: int, holder_id: int) -> bool:
    requester_ts = self._txn_timestamps.get(requester_id, 0)
    holder_ts = self._txn_timestamps.get(holder_id, 0)
    
    if requester_ts < holder_ts:
        return True  # 老事务等待年轻事务
    else:
        raise DeadlockError(
            f"年轻事务 {requester_id} (ts={requester_ts}) "
            f"不能等待老事务 {holder_id} (ts={holder_ts})，回滚"
        )
```

---

### 问题四：索引和数据分别落盘，崩溃后如何保证二者恢复到一致状态而不出现悬挂指针？

#### 答：

本数据库采用 **WAL（预写日志）+ 检查点 + 崩溃恢复** 的机制来保证索引和数据的一致性。

#### 核心原理：

**Write-Ahead Logging (WAL) 原则**：
> 任何对数据或索引的修改，在写入磁盘之前，必须先写入 WAL 日志并持久化。

这样在崩溃发生时，可以通过 WAL 日志重新应用（REDO）已提交的事务，或撤销（UNDO）未完成的事务，从而将数据库恢复到一致状态。

#### 实现机制：

**1. WAL 日志结构** (见 [wal.py](file:///d:/trae-bz/TraeProjects/131/docdb/wal/wal.py))

每条 WAL 记录包含：
- `LSN` (Log Sequence Number)：日志序列号，全局递增
- `txn_id`：所属事务 ID
- `entry_type`：记录类型
- `prev_lsn`：同一事务的上一条日志 LSN（用于链式回滚）
- `data`：操作数据
- `CRC`：校验和，检测日志损坏

支持的记录类型：
- `BEGIN` / `COMMIT` / `ROLLBACK`：事务生命周期
- `INSERT` / `UPDATE` / `DELETE`：文档数据操作
- `INDEX_INSERT` / `INDEX_DELETE`：索引操作
- `CHECKPOINT`：检查点

**2. 崩溃恢复流程** (见 [recovery.py](file:///d:/trae-bz/TraeProjects/131/docdb/recovery/recovery.py))

恢复分为三个阶段：

**阶段 1：分析阶段**
- 从最后一个检查点开始遍历 WAL
- 识别所有已提交的事务（有 COMMIT 记录）
- 识别所有未完成的活动事务（有 BEGIN 但无 COMMIT/ROLLBACK）

**阶段 2：REDO（重做）阶段**
- 重放所有已提交事务的操作
- 包括文档数据操作和索引操作
- 确保所有已提交的变更都反映在数据和索引中

**阶段 3：UNDO（撤销）阶段**
- 反向遍历未完成事务的日志
- 撤销所有未提交事务的变更
- 确保未提交的变更不会残留在数据和索引中

**3. 最终一致性保障：索引重建**

为了彻底消除悬挂指针（索引指向不存在的文档），在恢复完成后，如果有事务被重做或撤销，系统会**重建所有二级索引**：

- 基于当前数据文件中的所有文档
- 逐一重建每个 B 树索引
- 确保索引中的每个条目都指向真实存在的文档

**4. 一致性校验** (见 `validate_consistency` 方法)

恢复后可以进行一致性校验：
- 遍历每个索引的所有条目
- 检查每个条目标识的文档是否真实存在
- 报告任何悬挂引用（dangling reference）

**5. 检查点机制**

- 定期创建检查点（Checkpoint）
- 检查点时刻，数据和索引都已刷盘
- 恢复时只需从最后一个检查点开始回放，加快恢复速度

#### 悬挂指针防护总结：

| 防护层级 | 机制 | 效果 |
|---------|------|------|
| 第 1 层 | WAL 日志 | 崩溃后可重做已提交的索引变更 |
| 第 2 层 | UNDO 撤销 | 撤销未提交的索引变更 |
| 第 3 层 | 索引重建 | 基于实际数据重建索引，彻底消除悬挂 |
| 第 4 层 | 一致性校验 | 可主动检测并报告悬挂引用 |

---

## ACID 特性总结

### 原子性 (Atomicity)
- 通过 WAL + Undo Log 实现
- 事务中的所有操作要么全部成功，要么全部回滚
- 崩溃恢复时 UNDO 未完成的事务

### 一致性 (Consistency)
- 索引与数据同步更新
- 事务结束时数据保持一致状态
- 崩溃恢复后索引与数据重新对齐

### 隔离性 (Isolation)
- 采用两阶段锁协议 (2PL)
- 读写锁机制保证事务间的隔离
- Wait-Die 策略避免死锁

### 持久性 (Durability)
- WAL 预写日志保证
- 已提交事务的变更已写入 WAL 并刷盘
- 崩溃后可通过 WAL 完全恢复

---

## 使用示例

```python
from docdb import DocDB

# 打开数据库
db = DocDB('./mydb')
db.open()

# 获取集合
users = db.get_collection('users')

# 创建索引
users.create_index('idx_age', 'age')

# 插入文档
doc_id = users.insert_one({'name': 'Alice', 'age': 30, 'email': 'alice@example.com'})

# 查询（会自动选择索引或全表扫描）
result = users.find({'age': {'$gte': 25, '$lt': 35}})

# 更新
users.update_one({'name': 'Alice'}, {'$set': {'age': 31}})

# 事务
with db.transaction('users') as txn:
    col = db._get_collection_internal('users')
    col.insert_one({'name': 'Bob', 'age': 25}, txn)
    col.insert_one({'name': 'Charlie', 'age': 35}, txn)

# 关闭数据库
db.close()
```

---

## 测试验证

运行测试：
```bash
python tests/test_docdb.py
```

测试覆盖：
1. 基本 CRUD 操作
2. 二级索引与查询优化
3. 更新与删除操作
4. 数据持久化
5. 事务提交与回滚
6. 崩溃恢复
7. 原子更新
