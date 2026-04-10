from __future__ import annotations

import random
import time
import uuid
from dataclasses import dataclass
from typing import Dict, List

from .models import Log, Severity


@dataclass
class ServiceProfile:
    name: str
    base_latency_ms: int
    failure_rate: float
    traffic_share: float


class EcommerceLogSimulator:
    def __init__(self, seed: int = 42):
        self.random = random.Random(seed)
        self.services = [
            ServiceProfile("auth-service", 45, 0.01, 0.22),
            ServiceProfile("order-service", 90, 0.015, 0.32),
            ServiceProfile("payment-service", 120, 0.02, 0.18),
            ServiceProfile("recommendation-service", 70, 0.008, 0.28),
        ]
        self.service_names = [service.name for service in self.services]

    def _pick_service(self) -> ServiceProfile:
        weights = [service.traffic_share for service in self.services]
        return self.random.choices(self.services, weights=weights, k=1)[0]

    def generate_log(self, timestamp: int, minute_index: int = 0) -> Log:
        service = self._pick_service()
        traffic_spike = minute_index % 20 in {10, 11, 12}
        payment_incident = service.name == "payment-service" and minute_index % 30 in {14, 15}
        auth_incident = service.name == "auth-service" and minute_index % 25 in {7, 8}

        latency = max(5, int(self.random.gauss(service.base_latency_ms, service.base_latency_ms * 0.2)))
        severity = Severity.INFO
        status_code = 200
        message = "request completed"

        if traffic_spike and self.random.random() < 0.25:
            latency += self.random.randint(80, 220)
            severity = Severity.WARN
            message = "traffic spike causing elevated latency"

        if latency > 250 and severity.value < Severity.WARN.value:
            severity = Severity.WARN
            message = "latency SLO warning"

        failure_roll = self.random.random()
        failure_rate = service.failure_rate
        if payment_incident:
            failure_rate += 0.18
        if auth_incident:
            failure_rate += 0.12

        if failure_roll < failure_rate:
            severity = Severity.ERROR
            status_code = self.random.choice([401, 409, 429, 500, 502, 503])
            if service.name == "payment-service":
                message = "payment gateway timeout during checkout"
            elif service.name == "auth-service":
                message = "login token validation failed"
            elif service.name == "order-service":
                message = "order placement failed during inventory reservation"
            else:
                message = "recommendation fallback activated due to upstream timeout"

        if payment_incident and failure_roll < 0.08:
            severity = Severity.CRITICAL
            status_code = 503
            message = "payment processor outage detected"

        return Log(
            timestamp=timestamp,
            severity=severity,
            service=service.name,
            message=message,
            trace_id=str(uuid.uuid4())[:12],
            latency_ms=latency,
            status_code=status_code,
            metadata={
                "env": "prod",
                "region": self.random.choice(["ap-south-1", "ap-southeast-1"]),
                "traffic_spike": traffic_spike,
            },
        )

    def generate_batch(self, count: int, start_time: int, time_increment_ms: int = 10) -> List[Log]:
        logs: List[Log] = []
        for index in range(count):
            timestamp = start_time + (index * time_increment_ms)
            minute_index = (timestamp - start_time) // 60_000
            logs.append(self.generate_log(timestamp, minute_index=int(minute_index)))
        return logs

    def generate_live_window(self, seconds: int = 300, rate_per_second: int = 400) -> List[Log]:
        start_time = int(time.time() * 1000) - (seconds * 1000)
        return self.generate_batch(seconds * rate_per_second, start_time, max(1, 1000 // rate_per_second))

    def service_summary(self) -> Dict[str, Dict[str, float]]:
        return {
            service.name: {
                "base_latency_ms": service.base_latency_ms,
                "failure_rate": service.failure_rate,
                "traffic_share": service.traffic_share,
            }
            for service in self.services
        }
