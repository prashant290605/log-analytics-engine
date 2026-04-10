from __future__ import annotations

import time
import shutil
from pathlib import Path
from typing import Dict, List, Tuple

from src.engine import LogAnalyticsEngine
from src.models import Query, Severity
from src.query_engine import QueryEngine
from src.simulator import EcommerceLogSimulator


def get_memory_usage_mb() -> float:
    try:
        import psutil

        return psutil.Process().memory_info().rss / 1024 / 1024
    except ImportError:
        return -1.0


def percentile(values: List[float], ratio: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(len(ordered) * ratio))
    return ordered[index]


def build_engine(data_dir: Path, cache_capacity: int) -> LogAnalyticsEngine:
    engine = LogAnalyticsEngine(data_dir=data_dir, batch_size=2000, cache_capacity=cache_capacity)
    engine.load_alert_rules(Path("alerts.json"))
    return engine


def benchmark_dir(name: str) -> Path:
    root = Path(".benchmark_tmp")
    path = root / name
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True, exist_ok=True)
    return path


def benchmark_ingestion(num_logs: int = 120_000) -> Dict[str, float]:
    simulator = EcommerceLogSimulator(seed=13)
    logs = simulator.generate_batch(num_logs, start_time=1_704_067_200_000, time_increment_ms=5)

    results: Dict[str, float] = {}
    persistent_engine = build_engine(benchmark_dir("persistent"), cache_capacity=512)
    start = time.perf_counter()
    persistent_engine.ingest(logs)
    duration = time.perf_counter() - start
    results["with_persistence_logs_per_sec"] = round(num_logs / duration, 2)
    results["persistent_memory_mb"] = round(get_memory_usage_mb(), 2)

    memory_only_engine = build_engine(benchmark_dir("memory_only"), cache_capacity=512)
    memory_only_engine.pipeline.wal = None
    start = time.perf_counter()
    memory_only_engine.ingest(logs)
    duration = time.perf_counter() - start
    results["without_persistence_logs_per_sec"] = round(num_logs / duration, 2)

    return results


def benchmark_query_latency(num_logs: int = 120_000, num_queries: int = 400) -> Dict[str, float]:
    simulator = EcommerceLogSimulator(seed=22)
    logs = simulator.generate_batch(num_logs, start_time=1_704_067_200_000, time_increment_ms=8)

    cache_engine = build_engine(benchmark_dir("cache_on"), cache_capacity=256)
    cache_engine.ingest(logs)

    cached_times: List[float] = []
    uncached_times: List[float] = []
    cache_disabled = QueryEngine(cache_engine.indexer, cache_engine.metrics, cache=None)

    query = Query(
        start_time=1_704_067_200_000,
        end_time=1_704_067_200_000 + (num_logs * 8),
        severity=Severity.ERROR,
        keyword="payment",
    )
    for _ in range(num_queries):
        start = time.perf_counter()
        cache_disabled.execute(query, limit=200)
        uncached_times.append((time.perf_counter() - start) * 1000)

    cache_engine.query_engine.execute(query, limit=200)
    for _ in range(num_queries):
        start = time.perf_counter()
        cache_engine.query_engine.execute(query, limit=200)
        cached_times.append((time.perf_counter() - start) * 1000)

    return {
        "without_cache_avg_ms": round(sum(uncached_times) / len(uncached_times), 3),
        "without_cache_p95_ms": round(percentile(uncached_times, 0.95), 3),
        "with_cache_avg_ms": round(sum(cached_times) / len(cached_times), 3),
        "with_cache_p95_ms": round(percentile(cached_times, 0.95), 3),
    }


def benchmark_recovery(num_logs: int = 75_000) -> Dict[str, float]:
    simulator = EcommerceLogSimulator(seed=33)
    logs = simulator.generate_batch(num_logs, start_time=1_704_067_200_000, time_increment_ms=12)

    data_dir = benchmark_dir("recovery")
    writer_engine = build_engine(data_dir, cache_capacity=128)
    writer_engine.ingest(logs)

    recovery_engine = build_engine(data_dir, cache_capacity=128)
    start = time.perf_counter()
    recovered = recovery_engine.recover()
    duration_ms = (time.perf_counter() - start) * 1000

    return {
        "recovered_logs": recovered,
        "recovery_time_ms": round(duration_ms, 2),
        "recovery_logs_per_sec": round(recovered / (duration_ms / 1000), 2) if duration_ms else 0.0,
    }


def benchmark_alerts(num_logs: int = 80_000) -> Dict[str, float]:
    simulator = EcommerceLogSimulator(seed=44)
    logs = simulator.generate_batch(num_logs, start_time=1_704_067_200_000, time_increment_ms=10)

    engine = build_engine(benchmark_dir("alerts"), cache_capacity=128)
    start = time.perf_counter()
    alerts = engine.ingest(logs)
    duration = time.perf_counter() - start

    return {
        "alerts_triggered": len(alerts),
        "alert_processing_logs_per_sec": round(num_logs / duration, 2),
    }


def run_full_benchmark() -> None:
    print("=" * 78)
    print("DISTRIBUTED LOG MONITORING BENCHMARK")
    print("=" * 78)

    ingestion = benchmark_ingestion()
    queries = benchmark_query_latency()
    recovery = benchmark_recovery()
    alerts = benchmark_alerts()
    memory_mb = get_memory_usage_mb()

    print("\nIngestion Throughput")
    print(f"  With persistence:    {ingestion['with_persistence_logs_per_sec']:,.0f} logs/sec")
    print(f"  Without persistence: {ingestion['without_persistence_logs_per_sec']:,.0f} logs/sec")

    print("\nQuery Latency")
    print(f"  Without cache avg/p95: {queries['without_cache_avg_ms']} ms / {queries['without_cache_p95_ms']} ms")
    print(f"  With cache avg/p95:    {queries['with_cache_avg_ms']} ms / {queries['with_cache_p95_ms']} ms")

    print("\nRecovery")
    print(f"  WAL replay recovered:  {recovery['recovered_logs']:,} logs")
    print(f"  Replay duration:       {recovery['recovery_time_ms']} ms")
    print(f"  Replay throughput:     {recovery['recovery_logs_per_sec']:,.0f} logs/sec")

    print("\nAlerting")
    print(f"  Alerts triggered:      {alerts['alerts_triggered']}")
    print(f"  Processing throughput: {alerts['alert_processing_logs_per_sec']:,.0f} logs/sec")

    print("\nMemory")
    if memory_mb >= 0:
        print(f"  Resident memory:       {memory_mb:.2f} MB")
    else:
        print("  Resident memory:       unavailable (install psutil)")

    print("=" * 78)


if __name__ == "__main__":
    run_full_benchmark()
