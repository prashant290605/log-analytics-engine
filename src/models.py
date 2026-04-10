from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Dict, Optional


class Severity(Enum):
    DEBUG = 0
    INFO = 1
    WARN = 2
    ERROR = 3
    CRITICAL = 4

    @classmethod
    def from_string(cls, value: str) -> "Severity":
        return cls[value.upper()]


class AlertType(Enum):
    THRESHOLD = "threshold"
    ANOMALY = "anomaly"


@dataclass(frozen=True)
class Log:
    timestamp: int
    severity: Severity
    service: str
    message: str
    log_id: Optional[int] = None
    trace_id: Optional[str] = None
    latency_ms: Optional[int] = None
    status_code: Optional[int] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.timestamp < 0:
            raise ValueError("Timestamp cannot be negative")
        if not self.service:
            raise ValueError("Service name is required")

    @staticmethod
    def parse(line: str, log_id: int) -> "Log":
        parts = line.strip().split("|", 3)
        if len(parts) != 4:
            raise ValueError(f"Invalid log format: {line}")

        timestamp, severity_str, service, message = parts
        return Log(
            timestamp=int(timestamp),
            severity=Severity.from_string(severity_str),
            service=service,
            message=message,
            log_id=log_id,
        )

    @classmethod
    def from_dict(cls, payload: Dict[str, Any]) -> "Log":
        return cls(
            timestamp=int(payload["timestamp"]),
            severity=Severity.from_string(str(payload["severity"])),
            service=str(payload["service"]),
            message=str(payload["message"]),
            log_id=payload.get("log_id"),
            trace_id=payload.get("trace_id"),
            latency_ms=payload.get("latency_ms"),
            status_code=payload.get("status_code"),
            metadata=dict(payload.get("metadata") or {}),
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "timestamp": self.timestamp,
            "severity": self.severity.name,
            "service": self.service,
            "message": self.message,
            "log_id": self.log_id,
            "trace_id": self.trace_id,
            "latency_ms": self.latency_ms,
            "status_code": self.status_code,
            "metadata": self.metadata,
        }


@dataclass(frozen=True)
class Query:
    start_time: Optional[int] = None
    end_time: Optional[int] = None
    severity: Optional[Severity] = None
    service: Optional[str] = None
    keyword: Optional[str] = None

    def matches(self, log: Log) -> bool:
        if self.start_time is not None and log.timestamp < self.start_time:
            return False
        if self.end_time is not None and log.timestamp > self.end_time:
            return False
        if self.severity is not None and log.severity != self.severity:
            return False
        if self.service is not None and log.service != self.service:
            return False
        if self.keyword is not None and self.keyword.lower() not in log.message.lower():
            return False
        return True

    def cache_key(self) -> tuple[Any, ...]:
        return (
            self.start_time,
            self.end_time,
            self.severity.name if self.severity else None,
            self.service,
            self.keyword,
        )


@dataclass(frozen=True)
class AlertRule:
    name: str
    severity: Severity
    threshold: int
    window_ms: int
    service: Optional[str] = None
    alert_type: AlertType = AlertType.THRESHOLD
    stddev_multiplier: float = 3.0
    minimum_baseline: int = 10
    min_samples: int = 5
    description: str = ""

    @classmethod
    def from_dict(cls, payload: Dict[str, Any]) -> "AlertRule":
        return cls(
            name=str(payload["name"]),
            severity=Severity.from_string(str(payload["severity"])),
            threshold=int(payload.get("threshold", 0)),
            window_ms=int(payload["window_ms"]),
            service=payload.get("service"),
            alert_type=AlertType(str(payload.get("alert_type", "threshold")).lower()),
            stddev_multiplier=float(payload.get("stddev_multiplier", 3.0)),
            minimum_baseline=int(payload.get("minimum_baseline", 10)),
            min_samples=int(payload.get("min_samples", 5)),
            description=str(payload.get("description", "")),
        )


@dataclass
class Alert:
    rule_name: str
    trigger_time: int
    count: int
    threshold: float
    severity: Severity
    service: Optional[str] = None
    alert_type: AlertType = AlertType.THRESHOLD
    description: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "rule_name": self.rule_name,
            "trigger_time": self.trigger_time,
            "count": self.count,
            "threshold": self.threshold,
            "severity": self.severity.name,
            "service": self.service,
            "alert_type": self.alert_type.value,
            "description": self.description,
        }

    def __str__(self) -> str:
        service_suffix = f" on {self.service}" if self.service else ""
        time_str = datetime.fromtimestamp(self.trigger_time / 1000).strftime("%Y-%m-%d %H:%M:%S")
        return (
            f"ALERT [{self.rule_name}] at {time_str}: "
            f"{self.count} {self.severity.name} events{service_suffix} crossed {self.threshold:.2f}"
        )


@dataclass
class PerformanceMetrics:
    logs_ingested: int = 0
    logs_persisted: int = 0
    logs_recovered: int = 0
    ingestion_time_ms: float = 0.0
    queries_executed: int = 0
    total_query_time_ms: float = 0.0
    cache_hits: int = 0
    cache_misses: int = 0
    alerts_triggered: int = 0
    wal_replay_time_ms: float = 0.0

    @property
    def ingestion_throughput(self) -> float:
        if self.ingestion_time_ms == 0:
            return 0.0
        return (self.logs_ingested / self.ingestion_time_ms) * 1000

    @property
    def avg_query_latency_ms(self) -> float:
        if self.queries_executed == 0:
            return 0.0
        return self.total_query_time_ms / self.queries_executed

    @property
    def cache_hit_rate(self) -> float:
        total = self.cache_hits + self.cache_misses
        if total == 0:
            return 0.0
        return self.cache_hits / total

    def snapshot(self) -> Dict[str, Any]:
        return {
            "logs_ingested": self.logs_ingested,
            "logs_persisted": self.logs_persisted,
            "logs_recovered": self.logs_recovered,
            "ingestion_throughput": round(self.ingestion_throughput, 2),
            "queries_executed": self.queries_executed,
            "avg_query_latency_ms": round(self.avg_query_latency_ms, 2),
            "cache_hits": self.cache_hits,
            "cache_misses": self.cache_misses,
            "cache_hit_rate": round(self.cache_hit_rate, 4),
            "alerts_triggered": self.alerts_triggered,
            "wal_replay_time_ms": round(self.wal_replay_time_ms, 2),
        }
