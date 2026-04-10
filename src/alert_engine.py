from __future__ import annotations

import json
import math
import time
from collections import defaultdict, deque
from pathlib import Path
from typing import Deque, Dict, List, Optional, Tuple

from .models import Alert, AlertRule, AlertType, Log, PerformanceMetrics, Severity


class SlidingWindow:
    def __init__(self, window_size_ms: int):
        self.window_size_ms = window_size_ms
        self.events: Deque[Tuple[int, int]] = deque()

    def add(self, timestamp: int, log_id: int) -> None:
        self.events.append((timestamp, log_id))

    def expire(self, current_time: int) -> None:
        cutoff_time = current_time - self.window_size_ms
        while self.events and self.events[0][0] < cutoff_time:
            self.events.popleft()

    def count(self) -> int:
        return len(self.events)

    def clear(self) -> None:
        self.events.clear()


class AlertEngine:
    def __init__(self, metrics: Optional[PerformanceMetrics] = None, throttle_ms: int = 60_000):
        self.metrics = metrics or PerformanceMetrics()
        self.rules: Dict[Tuple[Severity, Optional[str]], List[AlertRule]] = defaultdict(list)
        self.windows: Dict[str, SlidingWindow] = {}
        self.count_history: Dict[str, Deque[int]] = defaultdict(lambda: deque(maxlen=24))
        self.last_sample_bucket: Dict[str, int] = {}
        self.last_triggered: Dict[str, int] = {}
        self.triggered_alerts: List[Alert] = []
        self.throttle_ms = throttle_ms

    def add_rule(self, rule: AlertRule) -> None:
        self.rules[(rule.severity, rule.service)].append(rule)
        self.windows[rule.name] = SlidingWindow(rule.window_ms)

    def load_rules_from_json(self, path: Path) -> List[AlertRule]:
        payload = json.loads(path.read_text(encoding="utf-8"))
        rules = [AlertRule.from_dict(item) for item in payload["rules"]]
        for rule in rules:
            self.add_rule(rule)
        return rules

    def _matching_rules(self, log: Log) -> List[AlertRule]:
        return self.rules[(log.severity, log.service)] + self.rules[(log.severity, None)]

    def _should_throttle(self, rule_name: str, current_time: int) -> bool:
        return current_time - self.last_triggered.get(rule_name, 0) < self.throttle_ms

    def _record_history(self, rule: AlertRule, count: int, timestamp: int) -> None:
        bucket = timestamp // rule.window_ms
        previous_bucket = self.last_sample_bucket.get(rule.name)
        if previous_bucket is None or bucket > previous_bucket:
            self.count_history[rule.name].append(count)
            self.last_sample_bucket[rule.name] = bucket

    def _threshold_exceeded(self, rule: AlertRule, count: int) -> tuple[bool, float]:
        if rule.alert_type == AlertType.THRESHOLD:
            return count > rule.threshold, float(rule.threshold)

        history = self.count_history[rule.name]
        if len(history) < rule.min_samples:
            return False, 0.0

        baseline = sum(history) / len(history)
        variance = sum((item - baseline) ** 2 for item in history) / len(history)
        stddev = math.sqrt(variance)
        dynamic_threshold = max(rule.minimum_baseline, baseline + (rule.stddev_multiplier * stddev))
        return count > dynamic_threshold and count > rule.threshold, dynamic_threshold

    def _trigger_alert(self, rule: AlertRule, count: int, threshold: float, timestamp: int) -> Alert:
        alert = Alert(
            rule_name=rule.name,
            trigger_time=timestamp,
            count=count,
            threshold=threshold,
            severity=rule.severity,
            service=rule.service,
            alert_type=rule.alert_type,
            description=rule.description,
        )
        self.triggered_alerts.append(alert)
        self.last_triggered[rule.name] = timestamp
        self.metrics.alerts_triggered += 1
        return alert

    def process_log(self, log: Log) -> List[Alert]:
        triggered: List[Alert] = []

        for rule in self._matching_rules(log):
            window = self.windows[rule.name]
            window.expire(log.timestamp)
            window.add(log.timestamp, log.log_id or -1)
            count = window.count()
            self._record_history(rule, count, log.timestamp)
            exceeded, threshold = self._threshold_exceeded(rule, count)

            if exceeded and not self._should_throttle(rule.name, log.timestamp):
                triggered.append(self._trigger_alert(rule, count, threshold, log.timestamp))

        return triggered

    def process_logs(self, logs: List[Log]) -> List[Alert]:
        all_alerts: List[Alert] = []
        for log in logs:
            all_alerts.extend(self.process_log(log))
        return all_alerts

    def get_alerts(
        self,
        severity: Optional[Severity] = None,
        service: Optional[str] = None,
        last_n_minutes: Optional[int] = None,
    ) -> List[Alert]:
        alerts = self.triggered_alerts
        if severity is not None:
            alerts = [alert for alert in alerts if alert.severity == severity]
        if service is not None:
            alerts = [alert for alert in alerts if alert.service == service]
        if last_n_minutes is not None:
            cutoff = int(time.time() * 1000) - (last_n_minutes * 60 * 1000)
            alerts = [alert for alert in alerts if alert.trigger_time >= cutoff]
        return alerts

    def clear(self) -> None:
        for window in self.windows.values():
            window.clear()
        self.count_history.clear()
        self.last_sample_bucket.clear()
        self.last_triggered.clear()
        self.triggered_alerts.clear()


def create_common_alerts() -> List[AlertRule]:
    return [
        AlertRule(
            name="global-critical-spike",
            severity=Severity.CRITICAL,
            threshold=5,
            window_ms=5 * 60 * 1000,
            description="Critical errors across the platform",
        ),
        AlertRule(
            name="payment-error-rate",
            severity=Severity.ERROR,
            threshold=18,
            window_ms=5 * 60 * 1000,
            service="payment-service",
            description="Payment flow failures in the last 5 minutes",
        ),
        AlertRule(
            name="auth-anomaly",
            severity=Severity.ERROR,
            threshold=12,
            window_ms=5 * 60 * 1000,
            service="auth-service",
            alert_type=AlertType.ANOMALY,
            stddev_multiplier=2.5,
            minimum_baseline=15,
            min_samples=6,
            description="Auth service error rate is anomalously high",
        ),
    ]
