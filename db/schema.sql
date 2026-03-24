CREATE DATABASE IF NOT EXISTS syspulse;
USE syspulse;

CREATE TABLE IF NOT EXISTS process_metrics (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    captured_at     DATETIME(3) NOT NULL,
    pid             INT,
    process_name    VARCHAR(255),
    cpu_percent     FLOAT,
    memory_mb       FLOAT,
    status          VARCHAR(50)
);

CREATE TABLE IF NOT EXISTS metrics_1min (
    window_start    DATETIME NOT NULL,
    process_name    VARCHAR(255),
    avg_memory_mb   FLOAT,
    max_memory_mb   FLOAT,
    avg_cpu_percent FLOAT,
    PRIMARY KEY (window_start, process_name)
);

CREATE TABLE IF NOT EXISTS memory_alerts (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    alerted_at      DATETIME(3) NOT NULL,
    process_name    VARCHAR(255),
    memory_mb       FLOAT,
    threshold_mb    FLOAT
);
