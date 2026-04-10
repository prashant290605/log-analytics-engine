from __future__ import annotations

from pathlib import Path

from src.engine import LogAnalyticsEngine
from src.models import Query, Severity
from src.simulator import EcommerceLogSimulator


def main() -> None:
    engine = LogAnalyticsEngine(data_dir=Path("data"), batch_size=2000, cache_capacity=512)
    engine.load_alert_rules(Path("alerts.json"))
    recovered = engine.recover()

    simulator = EcommerceLogSimulator(seed=7)
    logs = simulator.generate_live_window(seconds=180, rate_per_second=450)
    alerts = engine.ingest(logs)

    print("=" * 78)
    print("DISTRIBUTED LOG MONITORING DEMO")
    print("=" * 78)
    print(f"Recovered logs from WAL: {recovered}")
    print(f"Ingested logs in this run: {len(logs):,}")
    print(f"Alerts triggered during ingestion: {len(alerts)}")
    print()

    recent_payment_errors = engine.query(
        Query(
            severity=Severity.ERROR,
            service="payment-service",
            keyword="payment",
        ),
        limit=5,
    )

    print("Recent payment-service failures:")
    for log in recent_payment_errors:
        print(
            f"  {log.timestamp} | {log.severity.name:<8} | {log.service:<24} "
            f"| latency={log.latency_ms or 0:>4} ms | {log.message}"
        )

    metrics = engine.metrics_snapshot()
    dashboard = engine.dashboard_snapshot()

    print()
    print("System Metrics:")
    print(f"  Logs ingested: {metrics['logs_ingested']:,}")
    print(f"  Logs persisted: {metrics['logs_persisted']:,}")
    print(f"  Query latency avg: {metrics['avg_query_latency_ms']} ms")
    print(f"  Cache hit rate: {metrics['cache_hit_rate'] * 100:.2f}%")
    print(f"  Alerts triggered: {metrics['alerts_triggered']}")
    print()
    print("Service Health Snapshot:")
    for service in dashboard["service_health"]:
        print(
            f"  {service['service']:<24} volume={service['volume']:<6} "
            f"errors={service['errors']:<4} avg_latency={service['avg_latency_ms']} ms"
        )

    print()
    print("Next steps:")
    print("  1. Start the API: uvicorn api:app --reload")
    print("  2. Open dashboard: http://127.0.0.1:8000")
    print("  3. Run benchmarks: python benchmark.py")
    print("=" * 78)


if __name__ == "__main__":
    main()
