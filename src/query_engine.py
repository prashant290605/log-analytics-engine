from __future__ import annotations

import time
from typing import List, Optional

from .cache import LRUQueryCache
from .indexer import LogIndexer
from .models import Log, PerformanceMetrics, Query, Severity


class QueryEngine:
    def __init__(
        self,
        indexer: LogIndexer,
        metrics: Optional[PerformanceMetrics] = None,
        cache: Optional[LRUQueryCache] = None,
    ):
        self.indexer = indexer
        self.metrics = metrics or PerformanceMetrics()
        self.cache = cache

    def execute(self, query: Query, limit: Optional[int] = None) -> List[Log]:
        start = time.perf_counter()
        cache_key = (query.cache_key(), limit)

        cached = self.cache.get(cache_key) if self.cache is not None else None
        if cached is not None:
            self.metrics.cache_hits += 1
            self.metrics.queries_executed += 1
            self.metrics.total_query_time_ms += (time.perf_counter() - start) * 1000
            return cached

        if self.cache is not None:
            self.metrics.cache_misses += 1

        results = self.indexer.query(query)
        if limit is not None:
            results = results[:limit]

        if self.cache is not None:
            self.cache.set(cache_key, results)

        self.metrics.queries_executed += 1
        self.metrics.total_query_time_ms += (time.perf_counter() - start) * 1000
        return results

    def invalidate_cache(self) -> None:
        if self.cache is not None:
            self.cache.clear()

    def count(self, query: Query) -> int:
        return len(self.execute(query))

    def recent_logs(
        self,
        last_n_minutes: int = 5,
        severity: Optional[Severity] = None,
        service: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Log]:
        current_time = int(time.time() * 1000)
        query = Query(
            start_time=current_time - (last_n_minutes * 60 * 1000),
            end_time=current_time,
            severity=severity,
            service=service,
        )
        return self.execute(query, limit=limit)

    def service_errors(self, service: str, last_n_minutes: int = 60, limit: Optional[int] = None) -> List[Log]:
        return self.recent_logs(
            last_n_minutes=last_n_minutes,
            severity=Severity.ERROR,
            service=service,
            limit=limit,
        )

    def explain_query(self, query: Query) -> str:
        plan = ["Query Execution Plan:"]
        if query.service:
            plan.append(f"  1. Service filter via inverted index: {query.service}")
        if query.severity:
            plan.append(f"  2. Severity filter via inverted index: {query.severity.name}")
        if query.start_time is not None or query.end_time is not None:
            plan.append("  3. Time range scan via bucketed index")
        if query.keyword:
            plan.append(f"  4. In-memory keyword filter: {query.keyword}")
        if len(plan) == 1:
            plan.append("  1. Full scan across in-memory store")
        plan.append("  5. Stable timestamp sort")
        return "\n".join(plan)


class QueryBuilder:
    def __init__(self):
        self._start_time: Optional[int] = None
        self._end_time: Optional[int] = None
        self._severity: Optional[Severity] = None
        self._service: Optional[str] = None
        self._keyword: Optional[str] = None

    def time_range(self, start: int, end: int) -> "QueryBuilder":
        self._start_time = start
        self._end_time = end
        return self

    def last_minutes(self, minutes: int) -> "QueryBuilder":
        current_time = int(time.time() * 1000)
        self._start_time = current_time - (minutes * 60 * 1000)
        self._end_time = current_time
        return self

    def severity(self, severity: Severity) -> "QueryBuilder":
        self._severity = severity
        return self

    def service(self, service: str) -> "QueryBuilder":
        self._service = service
        return self

    def keyword(self, keyword: str) -> "QueryBuilder":
        self._keyword = keyword
        return self

    def build(self) -> Query:
        return Query(
            start_time=self._start_time,
            end_time=self._end_time,
            severity=self._severity,
            service=self._service,
            keyword=self._keyword,
        )

    def execute(self, engine: QueryEngine, limit: Optional[int] = None) -> List[Log]:
        return engine.execute(self.build(), limit=limit)
