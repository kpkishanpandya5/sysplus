import psutil
import time
import json
from datetime import datetime
from kafka import KafkaProducer

# --- Config ---
KAFKA_BROKER = "localhost:9092"
TOPIC = "system.metrics"
INTERVAL_SECONDS = 5
MEMORY_ALERT_THRESHOLD_MB = 500
MIN_MEMORY_MB = 50  # ignore processes using less than this

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


def collect_and_produce():
    now = datetime.now().isoformat()
    count = 0

    for proc in psutil.process_iter(["pid", "name", "cpu_percent", "memory_info", "status"]):
        try:
            info = proc.info
            memory_mb = round(info["memory_info"].rss / (1024 * 1024), 2)

            event = {
                "captured_at": now,
                "pid": info["pid"],
                "process_name": info["name"],
                "cpu_percent": info["cpu_percent"],
                "memory_mb": memory_mb,
                "status": info["status"],
                "alert": memory_mb > MEMORY_ALERT_THRESHOLD_MB
            }

            if memory_mb >= MIN_MEMORY_MB:
                producer.send(TOPIC, value=event)
                count += 1

        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue

    producer.flush()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Produced {count} events to '{TOPIC}'")


if __name__ == "__main__":
    print(f"SysPulse producer started. Broker: {KAFKA_BROKER} | Topic: {TOPIC}")
    while True:
        collect_and_produce()
        time.sleep(INTERVAL_SECONDS)
