# LabPulse — Sensor Telemetry, Data Storage & Alert Monitor

A lightweight Python + FastAPI + SQLite monitoring application that collects live multi-channel hardware/lab sensor readings (Temperature, Vibration, Pressure), stores time-series records in SQL, triggers automatic threshold alerts, and exports CSV reports.

## How to Run Locally
```bash
cd E:\Projects\LabPulse_Monitor
uvicorn app:app --reload --port 8010
```
Open in browser: `http://127.0.0.1:8010`
