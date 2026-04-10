from __future__ import annotations

import bisect
from collections import defaultdict, deque
from typing import Deque, Dict, List, Optional, Set

from .models import Log, Query, Severity


class LogIndexer:
    def __init__(self, bucket_size_ms: int = 60_000):
        self.bucket_size_ms = bucket_size_ms
        self.time_buckets: Dict[int, Deque[Log]] = defaultdict(deque)
        self.service_index: Dict[str, Set[int]] = defaultdict(set)
        self.severity_index: Dict[Severity, Set[int]] = defaultdict(set)
        self.log_store: Dict[int, Log] = {}
        self.bucket_list: List[int] = []
        self.total_logs = 0

    def _get_bucket_id(self, timestamp: int) -> int:
        return timestamp // self.bucket_size_ms

    def insert(self, log: Log) -> None:
        if log.log_id is None:
            raise ValueError("Log must have a log_id assigned")

        bucket_id = self._get_bucket_id(log.timestamp)
        is_new_bucket = bucket_id not in self.time_buckets
        self.time_buckets[bucket_id].append(log)

        if is_new_bucket:
            if not self.bucket_list or bucket_id > self.bucket_list[-1]:
                self.bucket_list.append(bucket_id)
            else:
                bisect.insort(self.bucket_list, bucket_id)

        self.service_index[log.service].add(log.log_id)
        self.severity_index[log.severity].add(log.log_id)
        self.log_store[log.log_id] = log
        self.total_logs += 1

    def bulk_insert(self, logs: List[Log]) -> None:
        for log in logs:
            self.insert(log)

    def get_time_range(self, start_time: Optional[int], end_time: Optional[int]) -> List[Log]:
        if not self.log_store:
            return []
        if start_time is None and end_time is None:
            return list(self.log_store.values())

        start_bucket = self._get_bucket_id(start_time) if start_time is not None else self.bucket_list[0]
        end_bucket = self._get_bucket_id(end_time) if end_time is not None else self.bucket_list[-1]

        start_idx = bisect.bisect_left(self.bucket_list, start_bucket)
        end_idx = bisect.bisect_right(self.bucket_list, end_bucket)

        results: List[Log] = []
        for bucket_id in self.bucket_list[start_idx:end_idx]:
            for log in self.time_buckets[bucket_id]:
                if start_time is not None and log.timestamp < start_time:
                    continue
                if end_time is not None and log.timestamp > end_time:
                    continue
                results.append(log)
        return results

    def query(self, query: Query) -> List[Log]:
        candidate_ids: Optional[Set[int]] = None

        if query.service is not None:
            service_ids = self.service_index.get(query.service, set())
            candidate_ids = set(service_ids) if candidate_ids is None else candidate_ids & service_ids

        if query.severity is not None:
            severity_ids = self.severity_index.get(query.severity, set())
            candidate_ids = set(severity_ids) if candidate_ids is None else candidate_ids & severity_ids

        if query.start_time is not None or query.end_time is not None:
            time_logs = self.get_time_range(query.start_time, query.end_time)
            if candidate_ids is not None:
                results = [log for log in time_logs if log.log_id in candidate_ids]
            else:
                results = time_logs
        elif candidate_ids is not None:
            results = [self.log_store[log_id] for log_id in candidate_ids]
        else:
            results = list(self.log_store.values())

        if query.keyword:
            keyword = query.keyword.lower()
            results = [log for log in results if keyword in log.message.lower()]

        results.sort(key=lambda item: item.timestamp)
        return results

    def reconstruct(self, logs: List[Log]) -> None:
        self.time_buckets.clear()
        self.service_index.clear()
        self.severity_index.clear()
        self.log_store.clear()
        self.bucket_list.clear()
        self.total_logs = 0
        self.bulk_insert(logs)

    def get_stats(self) -> Dict[str, float]:
        return {
            "total_logs": self.total_logs,
            "num_buckets": len(self.time_buckets),
            "num_services": len(self.service_index),
            "bucket_size_ms": self.bucket_size_ms,
            "avg_logs_per_bucket": self.total_logs / len(self.time_buckets) if self.time_buckets else 0.0,
        }
