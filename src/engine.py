from __future__ import annotations

from collections import defaultdict
from pathlib import Path
from typing import Dict, List, Optional

from .alert_engine import AlertEngine, create_common_alerts
from .cache import LRUQueryCache
from .indexer import LogIndexer
from .ingestion import AsyncIngestionManager, LogIngestionPipeline
from .models import Alert, AlertRule, Log, PerformanceMetrics, Query, Severity
from .persistence import WriteAheadLog
from .query_engine import QueryEngine


class LogAnalyticsEngine:
    def __init__(
        self,
        data_dir: Path,
        bucket_size_ms: int = 60_000,
        batch_size: int = 1000,
        cache_capacity: int = 256,
    ):
        self.data_dir = data_dir
        self.data_dir.mkdir(parents=True, exist_ok=True)

        self.metrics = PerformanceMetrics()
        self.indexer = LogIndexer(bucket_size_ms=bucket_size_ms)
        self.cache = LRUQueryCache(capacity=cache_capacity)
        self.query_engine = QueryEngine(self.indexer, self.metrics, self.cache)
        self.alert_engine = AlertEngine(self.metrics)
        self.wal = WriteAheadLog(self.data_dir / "logs.wal", self.metrics)
        self.pipeline = LogIngestionPipeline(
            indexer=self.indexer,
            alert_engine=self.alert_engine,
            wal=self.wal,
            query_engine=self.query_engine,
            batch_size=batch_size,
            metrics=self.metrics,
        )
        self.async_ingestion = AsyncIngestionManager(self.pipeline)

    def load_alert_rules(self, path: Optional[Path] = None) -> List[AlertRule]:
        self.alert_engine.clear()
        self.alert_engine = AlertEngine(self.metrics)
        self.pipeline.alert_engine = self.alert_engine

        if path and path.exists():
            return self.alert_engine.load_rules_from_json(path)

        rules = create_common_alerts()
        for rule in rules:
            self.alert_engine.add_rule(rule)
        return rules

    def recover(self) -> int:
        recovered = self.pipeline.recover()
        last_id = self.wal.get_last_log_id()
        self.pipeline.initialize_counter(last_id)
        return recovered

    def ingest(self, logs: List[Log]) -> List[Alert]:
        return self.pipeline.ingest_batch(logs)

    def query(self, query: Query, limit: Optional[int] = None) -> List[Log]:
        return self.query_engine.execute(query, limit=limit)

    def get_alerts(self, severity: Optional[Severity] = None, service: Optional[str] = None) -> List[Alert]:
        return self.alert_engine.get_alerts(severity=severity, service=service)

    def metrics_snapshot(self) -> Dict[str, object]:
        stats = self.indexer.get_stats()
        snapshot = self.metrics.snapshot()
        snapshot["index"] = stats
        snapshot["cache_size"] = len(self.cache)
        return snapshot

    def dashboard_snapshot(self, lookback_minutes: int = 15) -> Dict[str, object]:
        logs = self.query_engine.recent_logs(last_n_minutes=lookback_minutes)
        error_logs = [log for log in logs if log.severity.value >= Severity.ERROR.value]
        bucketed_volume: Dict[int, int] = defaultdict(int)
        bucketed_errors: Dict[int, int] = defaultdict(int)

        for log in logs:
            bucket = log.timestamp // 60_000
            bucketed_volume[bucket] += 1
            if log.severity.value >= Severity.ERROR.value:
                bucketed_errors[bucket] += 1

        ordered_buckets = sorted(bucketed_volume)
        volume_series = [{"minute": bucket, "count": bucketed_volume[bucket]} for bucket in ordered_buckets]
        error_series = [{"minute": bucket, "count": bucketed_errors.get(bucket, 0)} for bucket in ordered_buckets]

        service_health = []
        for service in sorted(self.indexer.service_index):
            service_logs = [log for log in logs if log.service == service]
            service_errors = [log for log in service_logs if log.severity.value >= Severity.ERROR.value]
            avg_latency = (
                sum(log.latency_ms or 0 for log in service_logs) / len(service_logs) if service_logs else 0.0
            )
            service_health.append(
                {
                    "service": service,
                    "volume": len(service_logs),
                    "errors": len(service_errors),
                    "avg_latency_ms": round(avg_latency, 1),
                }
            )

        return {
            "volume_series": volume_series,
            "error_series": error_series,
            "alerts": [alert.to_dict() for alert in self.get_alerts()][-10:],
            "service_health": service_health,
            "totals": {
                "logs": len(logs),
                "errors": len(error_logs),
                "error_rate": round((len(error_logs) / len(logs)) * 100, 2) if logs else 0.0,
            },
        }
