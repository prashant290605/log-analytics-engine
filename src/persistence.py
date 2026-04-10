from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from typing import Iterable, Iterator, Optional

from .models import Log, PerformanceMetrics


class WriteAheadLog:
    def __init__(self, wal_path: Path, metrics: Optional[PerformanceMetrics] = None):
        self.wal_path = wal_path
        self.metrics = metrics
        self.wal_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    def append(self, logs: Iterable[Log]) -> None:
        serialized = [json.dumps(log.to_dict(), separators=(",", ":")) for log in logs]
        if not serialized:
            return

        with self._lock, self.wal_path.open("a", encoding="utf-8") as handle:
            for record in serialized:
                handle.write(record)
                handle.write("\n")

        if self.metrics:
            self.metrics.logs_persisted += len(serialized)

    def replay(self) -> Iterator[Log]:
        if not self.wal_path.exists():
            return iter(())

        start = time.perf_counter()

        def _generator() -> Iterator[Log]:
            recovered = 0
            with self.wal_path.open("r", encoding="utf-8") as handle:
                for line in handle:
                    if not line.strip():
                        continue
                    recovered += 1
                    yield Log.from_dict(json.loads(line))
            if self.metrics:
                self.metrics.logs_recovered += recovered
                self.metrics.wal_replay_time_ms += (time.perf_counter() - start) * 1000

        return _generator()

    def get_last_log_id(self) -> int:
        if not self.wal_path.exists():
            return -1

        last_id = -1
        with self.wal_path.open("r", encoding="utf-8") as handle:
            for line in handle:
                if not line.strip():
                    continue
                payload = json.loads(line)
                log_id = payload.get("log_id")
                if isinstance(log_id, int) and log_id > last_id:
                    last_id = log_id
        return last_id
