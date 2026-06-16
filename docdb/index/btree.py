import os
import struct
import json
from typing import Optional, List, Tuple, Any
from docdb.utils import compare_values

B_TREE_ORDER = 32
BTREE_MAGIC = b"\xB2\xB2\xB2\xB2"

NODE_TYPE_INTERNAL = 0
NODE_TYPE_LEAF = 1


class BTreeNode:
    def __init__(self, order: int = B_TREE_ORDER, is_leaf: bool = True):
        self.order = order
        self.is_leaf = is_leaf
        self.keys: List[Any] = []
        self.values: List[Any] = []
        self.children: List["BTreeNode"] = []
        self.next_leaf: Optional["BTreeNode"] = None

    def is_full(self) -> bool:
        return len(self.keys) >= self.order - 1

    def split(self) -> "BTreeNode":
        mid = len(self.keys) // 2
        mid_key = self.keys[mid]

        new_node = BTreeNode(self.order, self.is_leaf)

        if self.is_leaf:
            new_node.keys = self.keys[mid:]
            new_node.values = self.values[mid:]
            self.keys = self.keys[:mid]
            self.values = self.values[:mid]
            new_node.next_leaf = self.next_leaf
            self.next_leaf = new_node
            return mid_key, new_node
        else:
            new_node.keys = self.keys[mid + 1:]
            new_node.children = self.children[mid + 1:]
            self.keys = self.keys[:mid]
            self.children = self.children[:mid + 1]
            return mid_key, new_node

    def insert_leaf(self, key, value) -> None:
        i = 0
        while i < len(self.keys) and compare_values(self.keys[i], key) < 0:
            i += 1

        if i < len(self.keys) and compare_values(self.keys[i], key) == 0:
            if value not in self.values[i]:
                self.values[i].append(value)
            return

        self.keys.insert(i, key)
        self.values.insert(i, [value])

    def insert_internal(self, key, child) -> None:
        i = 0
        while i < len(self.keys) and compare_values(self.keys[i], key) < 0:
            i += 1
        self.keys.insert(i, key)
        self.children.insert(i + 1, child)

    def find_leaf(self, key):
        if self.is_leaf:
            return self

        i = 0
        while i < len(self.keys) and compare_values(self.keys[i], key) <= 0:
            i += 1

        return self.children[i].find_leaf(key)

    def search(self, key) -> Optional[List]:
        leaf = self.find_leaf(key)

        for i, k in enumerate(leaf.keys):
            if compare_values(k, key) == 0:
                return leaf.values[i]
        return None

    def range_search(self, start_key, end_key, include_start: bool = True,
                     include_end: bool = True) -> List:
        results = []

        if self.is_leaf:
            i = 0
            while i < len(self.keys):
                cmp_start = compare_values(self.keys[i], start_key)
                cmp_end = compare_values(self.keys[i], end_key)

                if cmp_start >= 0 and cmp_end <= 0:
                    if (include_start or cmp_start > 0) and (include_end or cmp_end < 0):
                        results.extend(self.values[i])
                elif cmp_end > 0:
                    break
                i += 1
            return results

        i = 0
        while i < len(self.keys) and compare_values(self.keys[i], start_key) <= 0:
            i += 1

        return self.children[i].range_search(start_key, end_key, include_start, include_end)

    def remove(self, key, value=None) -> bool:
        if self.is_leaf:
            for i, k in enumerate(self.keys):
                if compare_values(k, key) == 0:
                    if value is None:
                        self.keys.pop(i)
                        self.values.pop(i)
                        return True
                    else:
                        if value in self.values[i]:
                            self.values[i].remove(value)
                            if not self.values[i]:
                                self.keys.pop(i)
                                self.values.pop(i)
                            return True
            return False

        i = 0
        while i < len(self.keys) and compare_values(self.keys[i], key) < 0:
            i += 1

        if i < len(self.keys) and compare_values(self.keys[i], key) == 0:
            child = self.children[i + 1]
            while not child.is_leaf:
                child = child.children[0]
            if child.keys:
                    self.keys[i] = child.keys[0]

        return self.children[i].remove(key, value)

    def min_keys(self) -> int:
        if self.is_leaf:
            return (self.order + 1) // 2 - 1
        return (self.order + 1) // 2 - 1

    def __repr__(self):
        return f"BTreeNode(leaf={self.is_leaf}, keys={self.keys[:3]})"


class BTree:
    def __init__(self, order: int = B_TREE_ORDER):
        self.order = order
        self.root = BTreeNode(order, is_leaf=True)
        self._size = 0

    def insert(self, key, value) -> None:
        if self.root.is_full():
            old_root = self.root
            self.root = BTreeNode(self.order, is_leaf=False)
            self.root.children.append(old_root)
            mid_key, new_node = old_root.split()
            self.root.keys.append(mid_key)
            self.root.children.append(new_node)

        self._insert_non_full(self.root, key, value)
        self._size += 1

    def _insert_non_full(self, node: BTreeNode, key, value) -> None:
        if node.is_leaf:
            node.insert_leaf(key, value)
            return

        i = 0
        while i < len(node.keys) and compare_values(node.keys[i], key) <= 0:
            i += 1

        child = node.children[i]
        if child.is_full():
            mid_key, new_node = child.split()
            node.insert_internal(mid_key, new_node)
            if compare_values(key, mid_key) > 0:
                child = node.children[i + 1]

        self._insert_non_full(child, key, value)

    def search(self, key) -> Optional[List]:
        if not self.root.keys:
            return None
        return self.root.search(key)

    def range_search(self, start_key, end_key, include_start: bool = True,
                     include_end: bool = True) -> List:
        if not self.root.keys:
            return []
        return self.root.range_search(start_key, end_key, include_start, include_end)

    def remove(self, key, value=None) -> bool:
        if not self.root.keys:
            return False

        result = self.root.remove(key, value)
        if result:
            self._size -= 1

        if not self.root.keys and not self.root.is_leaf:
            self.root = self.root.children[0]

        return result

    def size(self) -> int:
        return self._size

    def get_all_keys(self) -> List:
        keys = []
        if not self.root.keys:
            return keys

        node = self.root
        while not node.is_leaf:
            node = node.children[0]

        while node is not None:
            keys.extend(node.keys)
            node = node.next_leaf

        return keys

    def scan(self):
        if not self.root.keys:
            return

        node = self.root
        while not node.is_leaf:
            node = node.children[0]

        while node is not None:
            for i in range(len(node.keys)):
                for val in node.values[i]:
                    yield node.keys[i], val
            node = node.next_leaf
