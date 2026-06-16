from enum import IntEnum
from typing import Dict, List, Optional, Tuple, Any

from docdb.index.index_manager import IndexManager
from docdb.utils import get_field_value, compare_values


class QueryType(IntEnum):
    FULL_SCAN = 1
    INDEX_SCAN = 2
    INDEX_RANGE_SCAN = 3


class QueryPlan:
    def __init__(self, query_type: QueryType, index_name: str = None,
                 start_key=None, end_key=None,
                 include_start: bool = True, include_end: bool = True,
                 estimated_cost: float = 0.0):
        self.query_type = query_type
        self.index_name = index_name
        self.start_key = start_key
        self.end_key = end_key
        self.include_start = include_start
        self.include_end = include_end
        self.estimated_cost = estimated_cost

    def __repr__(self):
        if self.query_type == QueryType.FULL_SCAN:
            return f"QueryPlan(FULL_SCAN, cost={self.estimated_cost:.2f})"
        elif self.query_type == QueryType.INDEX_SCAN:
            return f"QueryPlan(INDEX_SCAN on {self.index_name}, cost={self.estimated_cost:.2f})"
        else:
            return f"QueryPlan(INDEX_RANGE_SCAN on {self.index_name}, cost={self.estimated_cost:.2f})"


class QueryPlanner:
    FULL_SCAN_COST_PER_DOC = 1.0
    INDEX_LOOKUP_COST = 5.0
    INDEX_RANGE_COST_PER_KEY = 0.5
    DOCUMENT_READ_COST = 2.0

    def __init__(self, index_manager: IndexManager):
        self._index_manager = index_manager

    def plan_query(self, query: dict, total_documents: int) -> QueryPlan:
        if not query:
            return QueryPlan(QueryType.FULL_SCAN, estimated_cost=total_documents * self.FULL_SCAN_COST_PER_DOC)

        best_plan = None
        best_cost = float("inf")

        for field_path, condition in query.items():
            plan = self._plan_for_field(field_path, condition, total_documents)
            if plan and plan.estimated_cost < best_cost:
                best_cost = plan.estimated_cost
                best_plan = plan

        full_scan_cost = total_documents * self.FULL_SCAN_COST_PER_DOC
        if best_plan is None or full_scan_cost < best_cost:
            return QueryPlan(QueryType.FULL_SCAN, estimated_cost=full_scan_cost)

        return best_plan

    def _plan_for_field(self, field_path: str, condition, total_documents: int) -> Optional[QueryPlan]:
        index_name = self._find_index_for_field(field_path)
        if index_name is None:
            return None

        index_size = self._index_manager.index_size(index_name)
        if index_size == 0:
            return None

        if isinstance(condition, dict):
            if "$eq" in condition:
                return self._plan_eq(index_name, condition["$eq"], total_documents)
            elif "$gt" in condition or "$gte" in condition or "$lt" in condition or "$lte" in condition:
                return self._plan_range(index_name, condition, total_documents)
            else:
                return None
        else:
            return self._plan_eq(index_name, condition, total_documents)

    def _find_index_for_field(self, field_path: str) -> Optional[str]:
        for name in self._index_manager.get_index_names():
            if self._index_manager.get_index_field(name) == field_path:
                return name
        return None

    def _plan_eq(self, index_name: str, value, total_documents: int) -> QueryPlan:
        index_size = self._index_manager.index_size(index_name)
        if index_size == 0:
            selectivity = 0
        else:
            selectivity = 1.0 / min(index_size, total_documents)

        estimated_matches = max(1, int(total_documents * selectivity))

        cost = self.INDEX_LOOKUP_COST + estimated_matches * self.DOCUMENT_READ_COST

        return QueryPlan(
            QueryType.INDEX_SCAN,
            index_name=index_name,
            start_key=value,
            end_key=value,
            estimated_cost=cost
        )

    def _plan_range(self, index_name: str, condition: dict, total_documents: int) -> QueryPlan:
        start_key = None
        end_key = None
        include_start = True
        include_end = True

        if "$gt" in condition:
            start_key = condition["$gt"]
            include_start = False
        elif "$gte" in condition:
            start_key = condition["$gte"]
            include_start = True

        if "$lt" in condition:
            end_key = condition["$lt"]
            include_end = False
        elif "$lte" in condition:
            end_key = condition["$lte"]
            include_end = True

        index_size = self._index_manager.index_size(index_name)
        selectivity = 0.3

        if start_key is not None and end_key is not None:
            selectivity = 0.1
        elif start_key is not None or end_key is not None:
            selectivity = 0.3

        estimated_matches = max(1, int(index_size * selectivity))

        cost = (self.INDEX_LOOKUP_COST +
                estimated_matches * self.INDEX_RANGE_COST_PER_KEY +
                estimated_matches * self.DOCUMENT_READ_COST)

        return QueryPlan(
            QueryType.INDEX_RANGE_SCAN,
            index_name=index_name,
            start_key=start_key,
            end_key=end_key,
            include_start=include_start,
            include_end=include_end,
            estimated_cost=cost
        )

    def explain(self, query: dict, total_documents: int) -> dict:
        plan = self.plan_query(query, total_documents)
        return {
            "query_type": plan.query_type.name,
            "index_name": plan.index_name,
            "estimated_cost": plan.estimated_cost,
            "total_documents": total_documents
        }

    def evaluate_query(self, doc: dict, query: dict) -> bool:
        if not query:
            return True

        for field_path, condition in query.items():
            value = get_field_value(doc, field_path)

            if isinstance(condition, dict):
                if "$eq" in condition:
                    if compare_values(value, condition["$eq"]) != 0:
                        return False
                elif "$ne" in condition:
                    if compare_values(value, condition["$ne"]) == 0:
                        return False
                elif "$gt" in condition:
                    if compare_values(value, condition["$gt"]) <= 0:
                        return False
                elif "$gte" in condition:
                    if compare_values(value, condition["$gte"]) < 0:
                        return False
                elif "$lt" in condition:
                    if compare_values(value, condition["$lt"]) >= 0:
                        return False
                elif "$lte" in condition:
                    if compare_values(value, condition["$lte"]) > 0:
                        return False
                elif "$in" in condition:
                    if not any(compare_values(value, v) == 0 for v in condition["$in"]):
                        return False
                elif "$exists" in condition:
                    exists = value is not None
                    if exists != condition["$exists"]:
                        return False
                else:
                    return False
            else:
                if compare_values(value, condition) != 0:
                    return False

        return True
