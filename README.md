# SysPulse

A real-time system monitoring pipeline that streams process-level CPU and memory metrics through Apache Kafka, persists them in MySQL, and visualises them in a live Grafana dashboard.

---

## Architecture

```
[psutil collector]
       |
       | JSON events (per process, every 5s)
       v
[Apache Kafka] — topic: system.metrics
       |
       | consumed in real time
       v
[sink.py consumer]
       |
       |--- INSERT --> process_metrics (raw, kept 24h)
       |--- INSERT --> memory_alerts   (kept 7 days)
       |--- INSERT --> metrics_1min    (aggregated, permanent)
       v
[MySQL]
       |
       v
[Grafana Dashboard]
```

---

## Features

- Collects CPU and memory usage for every running process every 5 seconds
- Filters out low-footprint processes (< 50 MB) to reduce noise
- Streams metrics as JSON events through a Kafka topic
- Detects and logs memory alerts when a process exceeds 500 MB
- Aggregates raw data into 1-minute windows for efficient historical queries
- Automatically cleans up raw data older than 24 hours
- Live Grafana dashboard with 5-second auto-refresh

---

## Project Structure

```
syspulse/
├── collector/
│   └── collect.py        # Kafka producer — collects metrics via psutil
├── consumer/
│   └── sink.py           # Kafka consumer — writes to MySQL
├── db/
│   └── schema.sql        # MySQL table definitions
├── docker-compose.yml    # Kafka + Zookeeper
└── README.md
```

---

## Tech Stack

| Tool | Role |
|------|------|
| Python `psutil` | System metrics collection |
| Apache Kafka 7.5.0 | Event streaming |
| Zookeeper 7.5.0 | Kafka coordination |
| MySQL | Persistent storage |
| Grafana OSS | Dashboard and visualisation |
| Docker Compose | Local infrastructure |

---

## Getting Started

### Prerequisites
- Python 3.8+
- MySQL running locally
- Docker Desktop

### 1. Start Kafka

```bash
docker-compose up -d
```

### 2. Set up the database

Open MySQL and run:
```sql
source db/schema.sql
```

### 3. Install Python dependencies

```bash
python -m venv venv
venv\Scripts\activate       # Windows
pip install psutil kafka-python mysql-connector-python
```

### 4. Configure credentials

Open `consumer/sink.py` and update the `DB_CONFIG` block with your MySQL password.

### 5. Run the pipeline

Open two terminals, both with the venv activated.

**Terminal 1 — Consumer (start first):**
```bash
python consumer/sink.py
```

**Terminal 2 — Producer:**
```bash
python collector/collect.py
```

### 6. Open Grafana

Go to `localhost:3000` (default credentials: `admin` / `admin`).

Add MySQL as a data source, then create panels using the queries below.

---

## Grafana Dashboard Queries

**Top 10 processes by memory (last 1 minute)**
```sql
SELECT process_name, ROUND(AVG(memory_mb), 2) AS avg_memory_mb
FROM process_metrics
WHERE captured_at >= NOW() - INTERVAL 1 MINUTE
GROUP BY process_name
ORDER BY avg_memory_mb DESC
LIMIT 10
```

**Memory over time for a specific process**
```sql
SELECT captured_at AS time, memory_mb
FROM process_metrics
WHERE process_name = 'chrome.exe'
  AND captured_at >= NOW() - INTERVAL 10 MINUTE
ORDER BY captured_at ASC
```

**Recent memory alerts**
```sql
SELECT alerted_at, process_name, memory_mb, threshold_mb
FROM memory_alerts
ORDER BY alerted_at DESC
LIMIT 20
```

**Total processes being tracked**
```sql
SELECT COUNT(DISTINCT process_name) AS total_processes
FROM process_metrics
WHERE captured_at >= NOW() - INTERVAL 1 MINUTE
```

---

## Database Schema

### `process_metrics`
Raw process snapshots. High write volume, retained for 24 hours.

| Column | Type | Description |
|--------|------|-------------|
| id | BIGINT | Auto-increment primary key |
| captured_at | DATETIME(3) | Timestamp with millisecond precision |
| pid | INT | Process ID |
| process_name | VARCHAR(255) | Process name |
| cpu_percent | FLOAT | CPU usage at capture time |
| memory_mb | FLOAT | RSS memory usage in MB |
| status | VARCHAR(50) | Process status (running, sleeping, etc.) |

### `metrics_1min`
Aggregated per-minute summaries. Permanent retention, used for historical dashboards.

| Column | Type | Description |
|--------|------|-------------|
| window_start | DATETIME | Start of the 1-minute window |
| process_name | VARCHAR(255) | Process name |
| avg_memory_mb | FLOAT | Average memory over the window |
| max_memory_mb | FLOAT | Peak memory over the window |
| avg_cpu_percent | FLOAT | Average CPU over the window |

### `memory_alerts`
Log of all threshold breaches. Retained for 7 days.

| Column | Type | Description |
|--------|------|-------------|
| id | BIGINT | Auto-increment primary key |
| alerted_at | DATETIME(3) | When the alert was triggered |
| process_name | VARCHAR(255) | Offending process |
| memory_mb | FLOAT | Memory at alert time |
| threshold_mb | FLOAT | Threshold that was crossed |

---

## Configuration

All thresholds are set as constants at the top of each file:

| Constant | File | Default | Description |
|----------|------|---------|-------------|
| `INTERVAL_SECONDS` | collect.py | 5 | Collection interval |
| `MIN_MEMORY_MB` | collect.py | 50 | Minimum memory to produce an event |
| `MEMORY_ALERT_THRESHOLD_MB` | collect.py / sink.py | 500 | Alert threshold |
| `AGGREGATE_EVERY` | sink.py | 60 | Aggregate after every N messages |
| `CLEANUP_EVERY` | sink.py | 500 | Run cleanup after every N messages |
