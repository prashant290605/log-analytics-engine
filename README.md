# Distributed Log Monitoring System

Production-style log analytics backend for an e-commerce platform with microservice traffic simulation, high-throughput ingestion, in-memory indexing, durable write-ahead logging, real-time alerting, REST APIs, and a lightweight observability dashboard.

This project upgrades a fast in-memory log engine into a resume-ready backend system that demonstrates practical systems design tradeoffs:

- High write throughput with batched ingestion
- Low-latency queries using time buckets and inverted indices
- Disk durability through a write-ahead log (WAL)
- Crash recovery by replaying persisted events into reconstructable in-memory indices
- Real-time threshold and anomaly-based alerting
- Cache-aware query execution
- FastAPI service layer and HTML dashboard
- E-commerce microservices simulation with realistic spikes and failures

## Problem Statement

Modern e-commerce systems run across many services, and operational issues rarely stay isolated:

- `auth-service` failures can block logins
- `order-service` latency can break checkout flow
- `payment-service` incidents can directly impact revenue
- `recommendation-service` slowdowns can hurt conversion

This project models a backend observability service that ingests logs from those services, persists them, indexes them in memory for fast access, exposes query/alert APIs, and surfaces a simple dashboard for operational visibility.

## Key Features

- Batched log ingestion with in-memory indexing
- WAL-backed persistence and restart recovery
- Async ingestion queue for non-blocking API writes
- Time-bucketed primary index for range scans
- Inverted indices for `service` and `severity`
- Query caching with LRU eviction and write-time invalidation
- Configurable JSON alert rules
- Threshold alerts and basic anomaly detection
- REST API for logs, queries, alerts, and metrics
- Built-in simulator for realistic e-commerce traffic
- Benchmark suite for throughput, latency, memory, cache, and recovery

## Architecture

```text
                  +-----------------------------+
                  |   simulator.py / clients    |
                  | auth / order / payment /    |
                  | recommendation log traffic  |
                  +--------------+--------------+
                                 |
                                 v
                     +------------------------+
                     | FastAPI API Layer      |
                     | POST /logs             |
                     | GET  /query            |
                     | GET  /alerts           |
                     | GET  /metrics          |
                     | GET  /                 |
                     +-----------+------------+
                                 |
                                 v
                  +-------------------------------+
                  | AsyncIngestionManager         |
                  | asyncio queue + batch flush   |
                  +---------------+---------------+
                                  |
                                  v
              +----------------------------------------------+
              | LogIngestionPipeline                         |
              | assign IDs -> WAL append -> in-memory index  |
              | -> cache invalidation -> alert evaluation    |
              +-------------+-------------------+------------+
                            |                   |
                            v                   v
                 +------------------+   +-------------------+
                 | WriteAheadLog    |   | AlertEngine       |
                 | JSONL append log |   | threshold +       |
                 | restart replay   |   | anomaly rules     |
                 +------------------+   +-------------------+
                            |
                            v
                 +-------------------------------+
                 | LogIndexer                    |
                 | time buckets                  |
                 | service inverted index        |
                 | severity inverted index       |
                 +---------------+---------------+
                                 |
                                 v
                      +----------------------+
                      | QueryEngine          |
                      | cache-aware queries  |
                      +----------+-----------+
                                 |
                                 v
                      +----------------------+
                      | Dashboard / API JSON |
                      +----------------------+
```

## Folder Structure

```text
.
|-- api.py
|-- alerts.json
|-- benchmark.py
|-- main.py
|-- requirements.txt
|-- README.md
|-- data/
|   `-- logs.wal                # created at runtime
`-- src/
    |-- __init__.py
    |-- alert_engine.py
    |-- cache.py
    |-- engine.py
    |-- indexer.py
    |-- ingestion.py
    |-- models.py
    |-- persistence.py
    |-- query_engine.py
    `-- simulator.py
```

## E-commerce Simulation

The simulator models four services:

- `auth-service`
- `order-service`
- `payment-service`
- `recommendation-service`

It generates:

- normal traffic
- traffic spikes
- latency warnings
- service-specific failures
- payment outage scenarios
- auth anomaly windows

Each synthetic log can include:

- timestamp
- severity
- service
- message
- trace ID
- latency
- status code
- metadata such as region and traffic-spike context

## Persistence and Recovery

Durability is handled through a lightweight write-ahead log:

- every ingested batch is appended to `data/logs.wal`
- logs are stored as JSON Lines for simple replay
- indices remain in memory for speed
- on restart, the engine replays WAL data and reconstructs all indices

This keeps the hot path simple while demonstrating a production-grade recovery story.

## API

Start the service:

```bash
pip install -r requirements.txt
uvicorn api:app --reload
```

Available endpoints:

- `POST /logs` -> ingest one or more logs
- `GET /query` -> query logs by time, severity, service, keyword
- `GET /alerts` -> fetch triggered alerts
- `GET /metrics` -> system and cache metrics
- `POST /simulate` -> generate synthetic platform traffic
- `GET /` -> HTML dashboard

### Example API Usage

Generate realistic traffic:

```bash
curl -X POST "http://127.0.0.1:8000/simulate?minutes=10&rate_per_second=300"
```

Ingest custom logs:

```bash
curl -X POST "http://127.0.0.1:8000/logs" ^
  -H "Content-Type: application/json" ^
  -d "{\"logs\":[{\"severity\":\"ERROR\",\"service\":\"payment-service\",\"message\":\"manual payment failure\",\"latency_ms\":410,\"status_code\":502}]}"
```

Query recent payment failures:

```bash
curl "http://127.0.0.1:8000/query?service=payment-service&severity=ERROR&keyword=payment&limit=20"
```

Fetch alerts:

```bash
curl "http://127.0.0.1:8000/alerts"
```

Fetch metrics:

```bash
curl "http://127.0.0.1:8000/metrics"
```

## Dashboard

The built-in dashboard shows:

- log volume over time
- error volume over time
- recent alerts
- service-level health summary
- query and cache metrics

Open it at:

```text
http://127.0.0.1:8000/
```

## Benchmark Results

Validated locally in this workspace using `python benchmark.py`.

Observed sample results:

- Ingestion with persistence: ~32K logs/sec
- Ingestion without persistence: ~75K logs/sec
- Query latency without cache: ~51 ms average
- Query latency with cache: ~0.003 ms average
- WAL recovery: 75K logs replayed in ~2.9s
- Alert processing throughput: ~35K logs/sec
- Resident memory during benchmark: ~69 MB

These numbers reflect the tradeoff between durability and raw throughput while showing the value of caching for repeated operational queries.

## Running the Project

### 1. Demo mode

```bash
python main.py
```

This:

- loads alert rules
- replays any prior WAL
- simulates e-commerce traffic
- ingests logs
- prints service health and metrics

### 2. API + dashboard

```bash
uvicorn api:app --reload
```

### 3. Benchmarks

```bash
python benchmark.py
```

## Alerting Model

Alert rules are stored in [`alerts.json`](./alerts.json).

Supported rule types:

- `threshold`
- `anomaly`

Examples included:

- global critical spike detection
- payment-service checkout failure thresholds
- auth-service anomaly detection
- order-service latency warning thresholds

## Design Notes

### Why keep indexing in memory?

- supports low-latency operational queries
- keeps the project focused on data structures and system design
- allows persistence to be simple and reconstructable

### Why WAL instead of a heavy database?

- demonstrates durability without hiding implementation detail behind infrastructure
- keeps local setup lightweight
- makes recovery logic explicit and interview-friendly

### Why async ingestion?

- API writes should not block on every index update
- batching improves throughput and amortizes persistence/index costs
- reflects real backend queueing patterns

### Why simple LRU caching?

- many observability queries repeat frequently
- an LRU policy is enough to show practical optimization thinking
- invalidation on writes avoids stale reads after new ingests

## Resume Framing

This project can be described as:

> Built a production-style distributed log monitoring backend for e-commerce microservices in Python, combining batched async ingestion, in-memory time-bucketed and inverted indexing, WAL-based durability, cache-optimized querying, real-time threshold/anomaly alerting, and a FastAPI dashboard/API surface.

## Future Improvements

- move WAL compaction and segment rotation into a background task
- add per-tenant isolation and retention policies
- add histogram-based latency aggregations
- support WebSocket alert streams
- add Prometheus/OpenTelemetry export
- introduce sharding or Kafka-backed ingestion for multi-node scale
- persist alert state across restarts

## License

MIT
