import csv
import io
import random
import sqlite3
import threading
import time
from datetime import datetime
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "labpulse.db"

app = FastAPI(title="LabPulse — Sensor Data Acquisition & Monitoring System")
app.mount("/static", StaticFiles(directory=str(BASE_DIR / "static")), name="static")

# Safe limits for each sensor channel (simple threshold rules)
THRESHOLDS = {
    "temperature_c": {"warn": 36.0, "critical": 42.0},
    "vibration_ums": {"warn": 12.0, "critical": 20.0},
    "pressure_mbar": {"warn": 1.5, "critical": 3.0},
}


class SensorPacket(BaseModel):
    temperature_c: float
    vibration_ums: float
    pressure_mbar: float
    node_id: str = "RACK-NODE-01"


def get_conn():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with get_conn() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS sensor_readings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                recorded_at TEXT NOT NULL,
                node_id TEXT NOT NULL,
                temperature_c REAL NOT NULL,
                vibration_ums REAL NOT NULL,
                pressure_mbar REAL NOT NULL,
                status TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS alert_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at TEXT NOT NULL,
                node_id TEXT NOT NULL,
                channel TEXT NOT NULL,
                measured_value REAL NOT NULL,
                severity TEXT NOT NULL,
                acknowledged INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        conn.commit()


def evaluate_packet(pkt: SensorPacket):
    """Check each sensor against warning/critical limits and record alerts."""
    overall = "NOMINAL"
    alerts = []
    values = {
        "temperature_c": pkt.temperature_c,
        "vibration_ums": pkt.vibration_ums,
        "pressure_mbar": pkt.pressure_mbar,
    }
    for channel, val in values.items():
        limits = THRESHOLDS[channel]
        if val >= limits["critical"]:
            overall = "CRITICAL"
            alerts.append((channel, val, "CRITICAL"))
        elif val >= limits["warn"]:
            if overall != "CRITICAL":
                overall = "WARNING"
            alerts.append((channel, val, "WARNING"))
    return overall, alerts


def store_packet(pkt: SensorPacket):
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    status, alerts = evaluate_packet(pkt)
    with get_conn() as conn:
        conn.execute(
            """
            INSERT INTO sensor_readings (recorded_at, node_id, temperature_c, vibration_ums, pressure_mbar, status)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (ts, pkt.node_id, pkt.temperature_c, pkt.vibration_ums, pkt.pressure_mbar, status),
        )
        for ch, val, sev in alerts:
            conn.execute(
                """
                INSERT INTO alert_events (created_at, node_id, channel, measured_value, severity, acknowledged)
                VALUES (?, ?, ?, ?, ?, 0)
                """,
                (ts, pkt.node_id, ch, val, sev),
            )
        conn.commit()
    return {"recorded_at": ts, "status": status, "alerts_triggered": len(alerts)}


def background_daq_loop():
    """Simulates a live lab sensor stream every 2 seconds."""
    while True:
        pkt = SensorPacket(
            temperature_c=round(random.uniform(24.0, 33.5), 2),
            vibration_ums=round(random.uniform(2.0, 8.5), 2),
            pressure_mbar=round(random.uniform(0.3, 1.1), 2),
        )
        store_packet(pkt)
        time.sleep(2)


@app.on_event("startup")
def on_startup():
    init_db()
    # Seed initial reading if DB is empty
    with get_conn() as conn:
        cnt = conn.execute("SELECT COUNT(*) FROM sensor_readings").fetchone()[0]
    if cnt == 0:
        store_packet(SensorPacket(temperature_c=27.4, vibration_ums=4.2, pressure_mbar=0.65))
    t = threading.Thread(target=background_daq_loop, daemon=True)
    t.start()


@app.get("/")
def home():
    return FileResponse(str(BASE_DIR / "static" / "index.html"))


@app.post("/api/ingest")
def ingest_reading(pkt: SensorPacket):
    return store_packet(pkt)


@app.post("/api/simulate-spike")
def simulate_spike():
    """Triggers a high vibration + temperature spike to demonstrate fault detection."""
    pkt = SensorPacket(
        temperature_c=round(random.uniform(43.0, 48.0), 2),
        vibration_ums=round(random.uniform(21.0, 26.0), 2),
        pressure_mbar=round(random.uniform(1.8, 3.4), 2),
    )
    return store_packet(pkt)


@app.get("/api/latest")
def get_latest(limit: int = 30):
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM sensor_readings ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
    data = [dict(r) for r in reversed(rows)]
    return {"readings": data, "latest": data[-1] if data else None}


@app.get("/api/alerts")
def get_alerts(limit: int = 20):
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM alert_events ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
    return {"alerts": [dict(r) for r in rows]}


@app.post("/api/alerts/{alert_id}/ack")
def acknowledge_alert(alert_id: int):
    with get_conn() as conn:
        cur = conn.execute("UPDATE alert_events SET acknowledged = 1 WHERE id = ?", (alert_id,))
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Alert not found")
    return {"acknowledged": True, "alert_id": alert_id}


@app.get("/api/export.csv")
def export_csv():
    with get_conn() as conn:
        rows = conn.execute("SELECT * FROM sensor_readings ORDER BY id DESC LIMIT 500").fetchall()
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["id", "recorded_at", "node_id", "temperature_c", "vibration_ums", "pressure_mbar", "status"])
    for r in rows:
        writer.writerow([r["id"], r["recorded_at"], r["node_id"], r["temperature_c"], r["vibration_ums"], r["pressure_mbar"], r["status"]])
    buf.seek(0)
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=labpulse_telemetry_report.csv"},
    )
