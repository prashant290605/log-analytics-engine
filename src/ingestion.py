from __future__ import annotations

import asyncio
import threading
import time
from dataclasses import dataclass, field
from typing import Iterable, List, Optional

from .alert_engine import AlertEngine
from .indexer import LogIndexer
from .models import Alert, Log, PerformanceMetrics
from .persistence import WriteAheadLog
from .query_engine import QueryEngine


@dataclass
class IngestionStats:
    parsed: int = 0
    failed: int = 0
    errors: List[str] = field(default_factory=list)


class LogIngestionPipeline:
    def __init__(
        self,
        indexer: LogIndexer,
        alert_engine: Optional[AlertEngine] = None,
        wal: Optional[WriteAheadLog] = None,
        query_engine: Optional[QueryEngine] = None,
        batch_size: int = 1000,
        metrics: Optional[PerformanceMetrics] = None,
    ):
        self.indexer = indexer
        self.alert_engine = alert_engine
        self.wal = wal
        self.query_engine = query_engine
        self.batch_size = batch_size
        self.metrics = metrics or PerformanceMetrics()
        self.stats = IngestionStats()

        self._next_log_id = 0
        self._buffer: List[Log] = []
        self._id_lock = threading.Lock()

    def initialize_counter(self, last_log_id: int) -> None:
        self._next_log_id = last_log_id + 1

    def _assign_log_id(self, log: Log) -> Log:
        if log.log_id is not None:
            return log
        with self._id_lock:
            assigned_id = self._next_log_id
            self._next_log_id += 1
        return Log(
            timestamp=log.timestamp,
            severity=log.severity,
            service=log.service,
            message=log.message,
            log_id=assigned_id,
            trace_id=log.trace_id,
            latency_ms=log.latency_ms,
            status_code=log.status_code,
            metadata=log.metadata,
        )

    def _flush_buffer(self) -> List[Alert]:
        if not self._buffer:
            return []

        batch = list(self._buffer)
        self._buffer.clear()

        if self.wal:
            self.wal.append(batch)
        self.indexer.bulk_insert(batch)
        if self.query_engine:
            self.query_engine.invalidate_cache()

        self.metrics.logs_ingested += len(batch)

        alerts: List[Alert] = []
        if self.alert_engine:
            alerts = self.alert_engine.process_logs(batch)
        return alerts

    def ingest_log(self, log: Log) -> List[Alert]:
        parsed_log = self._assign_log_id(log)
        self._buffer.append(parsed_log)
        self.stats.parsed += 1
        if len(self._buffer) >= self.batch_size:
            return self._flush_buffer()
        return []

    def ingest_batch(self, logs: Iterable[Log]) -> List[Alert]:
        start = time.perf_counter()
        all_alerts: List[Alert] = []
        for log in logs:
            all_alerts.extend(self.ingest_log(log))
        all_alerts.extend(self._flush_buffer())
        self.metrics.ingestion_time_ms += (time.perf_counter() - start) * 1000
        return all_alerts

    def recover(self) -> int:
        if not self.wal:
            return 0

        recovered_logs = list(self.wal.replay())
        if not recovered_logs:
            return 0

        self.indexer.reconstruct(recovered_logs)
        if self.alert_engine:
            self.alert_engine.clear()
            self.alert_engine.process_logs(recovered_logs)
        self.initialize_counter(max(log.log_id or -1 for log in recovered_logs))
        if self.query_engine:
            self.query_engine.invalidate_cache()
        return len(recovered_logs)

    def finalize(self) -> List[Alert]:
        return self._flush_buffer()


class AsyncIngestionManager:
    def __init__(self, pipeline: LogIngestionPipeline, queue_size: int = 20_000, flush_interval_ms: int = 250):
        self.pipeline = pipeline
        self.queue: "asyncio.Queue[Log]" = asyncio.Queue(maxsize=queue_size)
        self.flush_interval_ms = flush_interval_ms
        self._worker_task: Optional[asyncio.Task[None]] = None
        self._running = False

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._worker_task = asyncio.create_task(self._worker_loop())

    async def stop(self) -> None:
        self._running = False
        if self._worker_task:
            await self._worker_task
        self.pipeline.finalize()

    async def submit(self, log: Log) -> None:
        await self.queue.put(log)

    async def submit_batch(self, logs: List[Log]) -> None:
        for log in logs:
            await self.queue.put(log)

    async def _worker_loop(self) -> None:
        while self._running or not self.queue.empty():
            batch: List[Log] = []
            start = time.perf_counter()

            while len(batch) < self.pipeline.batch_size:
                timeout = max(0.0, (self.flush_interval_ms / 1000) - (time.perf_counter() - start))
                try:
                    log = await asyncio.wait_for(self.queue.get(), timeout=timeout if timeout > 0 else 0.001)
                    batch.append(log)
                except asyncio.TimeoutError:
                    break

            if batch:
                self.pipeline.ingest_batch(batch)
