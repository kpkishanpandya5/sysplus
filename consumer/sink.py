import json
import mysql.connector
from datetime import datetime
from kafka import KafkaConsumer

AGGREGATE_EVERY = 60    # run aggregation every N messages
CLEANUP_EVERY   = 500   # run cleanup every N messages
message_count   = 0

# --- Config ---
KAFKA_BROKER = "localhost:9092"
TOPIC = "system.metrics"
MEMORY_ALERT_THRESHOLD_MB = 500

DB_CONFIG = {
    "host": "localhost",
    "user": "",
    "password": "",
    "database": "syspulse"
}

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_BROKER,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="latest",       # start from newest events
    group_id="syspulse-sink-group"    # consumer group
)


def get_connection():
    return mysql.connector.connect(**DB_CONFIG)


def handle_event(event):
    conn = get_connection()
    cursor = conn.cursor()

    cursor.execute("""
        INSERT INTO process_metrics (captured_at, pid, process_name, cpu_percent, memory_mb, status)
        VALUES (%s, %s, %s, %s, %s, %s)
    """, (
        event["captured_at"],
        event["pid"],
        event["process_name"],
        event["cpu_percent"],
        event["memory_mb"],
        event["status"]
    ))

    if event.get("alert"):
        cursor.execute("""
            INSERT INTO memory_alerts (alerted_at, process_name, memory_mb, threshold_mb)
            VALUES (%s, %s, %s, %s)
        """, (
            event["captured_at"],
            event["process_name"],
            event["memory_mb"],
            MEMORY_ALERT_THRESHOLD_MB
        ))
        print(f"[ALERT] {event['process_name']} using {event['memory_mb']} MB")

    conn.commit()
    cursor.close()
    conn.close()


def aggregate(conn):
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO metrics_1min (window_start, process_name, avg_memory_mb, max_memory_mb, avg_cpu_percent)
        SELECT
            DATE_FORMAT(captured_at, '%Y-%m-%d %H:%i:00') AS window_start,
            process_name,
            ROUND(AVG(memory_mb), 2),
            ROUND(MAX(memory_mb), 2),
            ROUND(AVG(cpu_percent), 2)
        FROM process_metrics
        WHERE captured_at >= NOW() - INTERVAL 2 MINUTE
        GROUP BY window_start, process_name
        ON DUPLICATE KEY UPDATE
            avg_memory_mb  = VALUES(avg_memory_mb),
            max_memory_mb  = VALUES(max_memory_mb),
            avg_cpu_percent = VALUES(avg_cpu_percent)
    """)
    conn.commit()
    cursor.close()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Aggregated into metrics_1min")


def cleanup(conn):
    cursor = conn.cursor()
    cursor.execute("DELETE FROM process_metrics WHERE captured_at < NOW() - INTERVAL 24 HOUR")
    cursor.execute("DELETE FROM memory_alerts WHERE alerted_at < NOW() - INTERVAL 7 DAY")
    conn.commit()
    cursor.close()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Cleanup done")


if __name__ == "__main__":
    print(f"SysPulse consumer started. Broker: {KAFKA_BROKER} | Topic: {TOPIC} | Group: syspulse-sink-group")
    for message in consumer:
        handle_event(message.value)
        message_count += 1

        if message_count % AGGREGATE_EVERY == 0:
            conn = get_connection()
            aggregate(conn)
            conn.close()

        if message_count % CLEANUP_EVERY == 0:
            conn = get_connection()
            cleanup(conn)
            conn.close()
