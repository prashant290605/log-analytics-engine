from __future__ import annotations

import asyncio
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, Query as ApiQuery
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

from src.engine import LogAnalyticsEngine
from src.models import Log, Query, Severity
from src.simulator import EcommerceLogSimulator


DATA_DIR = Path(os.getenv("LOG_ENGINE_DATA_DIR", "data"))
RULES_PATH = Path(os.getenv("LOG_ENGINE_ALERT_RULES", "alerts.json"))
engine = LogAnalyticsEngine(DATA_DIR)
simulator = EcommerceLogSimulator()
background_simulation_task: Optional[asyncio.Task[None]] = None


class LogIn(BaseModel):
    timestamp: Optional[int] = None
    severity: str
    service: str
    message: str
    trace_id: Optional[str] = None
    latency_ms: Optional[int] = None
    status_code: Optional[int] = None
    metadata: Dict[str, Any] = Field(default_factory=dict)

    def to_log(self) -> Log:
        return Log(
            timestamp=self.timestamp or int(time.time() * 1000),
            severity=Severity.from_string(self.severity),
            service=self.service,
            message=self.message,
            trace_id=self.trace_id,
            latency_ms=self.latency_ms,
            status_code=self.status_code,
            metadata=self.metadata,
        )


class IngestRequest(BaseModel):
    logs: List[LogIn]


@asynccontextmanager
async def lifespan(_: FastAPI):
    engine.load_alert_rules(RULES_PATH if RULES_PATH.exists() else None)
    engine.recover()
    await engine.async_ingestion.start()
    yield
    await engine.async_ingestion.stop()


app = FastAPI(
    title="Distributed Log Monitoring System",
    version="1.0.0",
    description="Production-style log monitoring engine for e-commerce microservices.",
    lifespan=lifespan,
)


@app.get("/", response_class=HTMLResponse)
async def dashboard() -> str:
    snapshot = engine.dashboard_snapshot()
    volume_points = snapshot["volume_series"][-12:]
    error_points = snapshot["error_series"][-12:]
    alerts = snapshot["alerts"][-5:]
    services = snapshot["service_health"]

    def bars(points: List[Dict[str, Any]], color: str) -> str:
        max_count = max([point["count"] for point in points], default=1)
        rows = []
        for point in points:
            width = int((point["count"] / max_count) * 100) if max_count else 0
            rows.append(
                f"<div class='bar-row'><span>{point['minute'] % 10000}</span>"
                f"<div class='bar'><div class='fill' style='width:{max(width, 2)}%;background:{color}'></div></div>"
                f"<strong>{point['count']}</strong></div>"
            )
        return "".join(rows) or "<p>No data yet.</p>"

    alert_rows = "".join(
        f"<li><strong>{alert['rule_name']}</strong> ({alert['alert_type']}) - {alert['count']} events</li>"
        for alert in alerts
    ) or "<li>No alerts triggered</li>"

    service_rows = "".join(
        "<tr>"
        f"<td>{service['service']}</td>"
        f"<td>{service['volume']}</td>"
        f"<td>{service['errors']}</td>"
        f"<td>{service['avg_latency_ms']}</td>"
        "</tr>"
        for service in services
    ) or "<tr><td colspan='4'>No traffic yet</td></tr>"

    metrics = engine.metrics_snapshot()
    return f"""
    <html>
      <head>
        <title>Log Monitoring Dashboard</title>
        <style>
          body {{ font-family: 'Segoe UI', sans-serif; margin: 0; background: linear-gradient(135deg,#08111f,#10233d); color: #f3f7fb; }}
          .wrap {{ max-width: 1100px; margin: 0 auto; padding: 32px; }}
          .hero {{ display: grid; grid-template-columns: repeat(auto-fit,minmax(180px,1fr)); gap: 16px; margin-bottom: 24px; }}
          .card {{ background: rgba(255,255,255,0.08); border: 1px solid rgba(255,255,255,0.12); border-radius: 18px; padding: 18px; box-shadow: 0 12px 30px rgba(0,0,0,0.25); }}
          h1,h2 {{ margin-top: 0; }}
          .grid {{ display: grid; grid-template-columns: 1.3fr 1fr; gap: 20px; }}
          .bar-row {{ display: grid; grid-template-columns: 70px 1fr 48px; align-items: center; gap: 12px; margin-bottom: 10px; }}
          .bar {{ background: rgba(255,255,255,0.1); height: 10px; border-radius: 999px; overflow: hidden; }}
          .fill {{ height: 100%; border-radius: 999px; }}
          table {{ width: 100%; border-collapse: collapse; }}
          td,th {{ padding: 10px; border-bottom: 1px solid rgba(255,255,255,0.08); text-align: left; }}
          ul {{ padding-left: 18px; }}
          @media (max-width: 800px) {{ .grid {{ grid-template-columns: 1fr; }} }}
        </style>
      </head>
      <body>
        <div class="wrap">
          <h1>E-commerce Log Monitoring</h1>
          <div class="hero">
            <div class="card"><h2>{snapshot['totals']['logs']}</h2><p>Logs in last 15 minutes</p></div>
            <div class="card"><h2>{snapshot['totals']['errors']}</h2><p>Error + critical events</p></div>
            <div class="card"><h2>{snapshot['totals']['error_rate']}%</h2><p>Error rate</p></div>
            <div class="card"><h2>{metrics['ingestion_throughput']}</h2><p>Logs/sec observed</p></div>
          </div>
          <div class="grid">
            <div class="card">
              <h2>Log Volume</h2>
              {bars(volume_points, "#45d7b6")}
              <h2>Error Volume</h2>
              {bars(error_points, "#ff7b72")}
            </div>
            <div class="card">
              <h2>Recent Alerts</h2>
              <ul>{alert_rows}</ul>
              <h2>Cache + Query Metrics</h2>
              <p>Queries executed: {metrics['queries_executed']}</p>
              <p>Average latency: {metrics['avg_query_latency_ms']} ms</p>
              <p>Cache hit rate: {round(metrics['cache_hit_rate'] * 100, 2)}%</p>
            </div>
          </div>
          <div class="card" style="margin-top:20px;">
            <h2>Service Health</h2>
            <table>
              <thead><tr><th>Service</th><th>Volume</th><th>Errors</th><th>Avg Latency (ms)</th></tr></thead>
              <tbody>{service_rows}</tbody>
            </table>
          </div>
        </div>
      </body>
    </html>
    """


@app.post("/logs")
async def ingest_logs(request: IngestRequest) -> Dict[str, Any]:
    logs = [entry.to_log() for entry in request.logs]
    await engine.async_ingestion.submit_batch(logs)
    return {"accepted": len(logs), "queue_depth": engine.async_ingestion.queue.qsize()}


@app.get("/query")
async def query_logs(
    start_time: Optional[int] = None,
    end_time: Optional[int] = None,
    severity: Optional[str] = None,
    service: Optional[str] = None,
    keyword: Optional[str] = None,
    limit: int = ApiQuery(default=100, le=1000),
) -> Dict[str, Any]:
    query = Query(
        start_time=start_time,
        end_time=end_time,
        severity=Severity.from_string(severity) if severity else None,
        service=service,
        keyword=keyword,
    )
    logs = engine.query(query, limit=limit)
    return {"count": len(logs), "logs": [log.to_dict() for log in logs]}


@app.get("/alerts")
async def get_alerts(
    severity: Optional[str] = None,
    service: Optional[str] = None,
) -> Dict[str, Any]:
    alerts = engine.get_alerts(
        severity=Severity.from_string(severity) if severity else None,
        service=service,
    )
    return {"count": len(alerts), "alerts": [alert.to_dict() for alert in alerts]}


@app.get("/metrics")
async def get_metrics() -> Dict[str, Any]:
    return engine.metrics_snapshot()


@app.post("/simulate")
async def simulate_traffic(
    minutes: int = ApiQuery(default=15, ge=1, le=120),
    rate_per_second: int = ApiQuery(default=500, ge=10, le=5000),
) -> Dict[str, Any]:
    logs = simulator.generate_live_window(seconds=minutes * 60, rate_per_second=rate_per_second)
    await engine.async_ingestion.submit_batch(logs)
    return {"generated": len(logs), "services": simulator.service_summary()}
