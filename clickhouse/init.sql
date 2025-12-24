CREATE DATABASE IF NOT EXISTS sensors;
USE sensors;

DROP TABLE IF EXISTS sensor_events;
DROP TABLE IF EXISTS sensor_anomalies;

CREATE TABLE sensor_events
(
  ts DateTime64(3),
  sensor_id String,
  sensor_type LowCardinality(String),
  value Float64,
  unit LowCardinality(String),
  location LowCardinality(String),
  is_anomaly UInt8 DEFAULT 0,
  ingested_at DateTime64(3) DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (sensor_type, sensor_id, ts);

CREATE TABLE sensor_anomalies
(
  ts DateTime64(3),
  sensor_id String,
  sensor_type LowCardinality(String),
  value Float64,
  unit LowCardinality(String),
  location LowCardinality(String),
  is_anomaly UInt8 DEFAULT 1,
  ingested_at DateTime64(3) DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (sensor_type, sensor_id, ts);
