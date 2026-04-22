# Real-Time IoT Sensor Anomaly Detection Pipeline

An end-to-end, production-grade streaming data pipeline for detecting anomalies in IoT sensor data using Spark Structured Streaming and Online Machine Learning.

## 🚀 Overview

This project demonstrates a robust architecture for handling high-velocity IoT data. It features a Java-based data producer that can either simulate synthetic sensor data (with anomaly/drift injection) or replay real-world datasets. The streaming engine, powered by Apache Spark, processes these messages in real-time, applying online learning models via the River library to identify anomalies and concept drift as they happen.

### Key Goals:
- **Real-Time Processing:** Low-latency anomaly detection using Spark Structured Streaming.
- **Online ML:** Continuous model updates without retraining from scratch using River.
- **Concept Drift Detection:** Identifying shifts in data distribution (e.g., sensor degradation).
- **Hybrid Data Strategy:** Replay real-world Kaggle datasets or generate synthetic telemetry.
- **Production Readiness:** Dockerized environment, exactly-once semantics, and comprehensive monitoring.

## 🏗 Architecture

```mermaid
graph LR
    subgraph "Data Source"
        A[Java Producer] -->|Synthetic/Replay| B[Kafka]
    end

    subgraph "Stream Processing"
        B -->|Consume| C[PySpark Streaming]
        C -->|Feature Engineering| D[Online ML - River]
        D -->|Anomaly Score| E[Drift Detection - ADWIN]
    end

    subgraph "Storage & Visualization"
        E -->|Write| F[(InfluxDB 2.x)]
        F --> G[Grafana]
    end

    C -.->|Checkpoints| H[(S3/HDFS/Local)]
```

## 🛠 Tech Stack

- **Producer:** Java 17+ (Kafka Client / Eclipse Paho)
- **Messaging:** Apache Kafka & Zookeeper
- **Processing:** Apache Spark 3.5 (PySpark)
- **Machine Learning:** River (Online ML for Python)
- **Storage:** InfluxDB 2.x (Time-series optimized)
- **Visualization:** Grafana
- **Orchestration:** Docker Compose

## 🏁 Quickstart

1. **Clone the repository:**
   ```bash
   git clone <repo-url>
   cd iot-sensor-anomaly
   ```

2. **Set up environment variables:**
   ```bash
   cp .env.example .env
   ```

3. **Launch the entire stack:**
   ```bash
   docker-compose up -d
   ```

## 🚀 Quick Demo (End-to-End MVP)

Once the infrastructure is running, follow these steps to see the real-time anomaly detection pipeline in action:

1. **Start the Spark Structured Streaming Job (Avro Mode):**
   Open a new terminal and submit the PySpark job to the cluster:
   ```bash
   docker-compose exec -e HADOOP_USER_NAME=spark spark-master spark-submit \
     --master spark://spark-master:7077 \
     --conf spark.jars.ivy=/tmp/.ivy \
     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.spark:spark-avro_2.12:3.5.0 \
     /opt/bitnami/spark/jobs/anomaly_detection.py
   ```
   *(Note the addition of the `spark-avro` package).*

2. **Start the Java Producer (Synthetic Mode):**
   Open a second terminal. You will run the producer locally to inject data with anomalies:
   ```bash
   cd producer
   mvn clean compile
   # Run with 10% anomaly probability to see frequent spikes
   ANOMALY_PROBABILITY=0.1 mvn exec:java
   ```

3. **View the Live Dashboard:**
   - Open your browser and navigate to **Grafana**: [http://localhost:3000](http://localhost:3000)
   - **Login**: `admin` / `admin` (or as configured in `.env`)
   - Go to **Dashboards** > **IoT Sensor Anomaly Detection**.
   - You will see live temperature data flowing in, with red markers highlighting detected anomalies!

## 🗺 Roadmap

- [x] **Phase 1:** Java Producer with Synthetic + Replay modes.
- [x] **Phase 2:** Spark Structured Streaming integration with Kafka.
- [x] **Phase 3:** InfluxDB Sink and Grafana Dashboard setup (MVP Complete).
- [x] **Phase 4:** Online ML implementation with River (HalfSpaceTrees).
- [x] **Phase 5:** Advanced Drift Detection and Automated Retraining logic.
- [x] **Phase 7:** Observability & Monitoring with Prometheus.
- [x] **Phase 8:** Model Persistence & Advanced Drift Handling.
- [x] **Phase 9:** Schema Registry & Avro Integration.
- [x] **Phase 10:** Model Performance & ML Accuracy Dashboard (Current).

## 🧠 Advanced Machine Learning Features
- **Online Learning:** The River `HalfSpaceTrees` model learns incrementally from each micro-batch.
- **Concept Drift:** The `ADWIN` drift detector monitors the temperature distribution. If drift is detected, the anomaly model and statistics trackers are automatically reset to learn the "new normal" without skewing historical metrics.
- **Model Persistence:** Models are periodically saved to disk as `.pkl` files and reloaded upon container restart to ensure fault tolerance.
- **Performance Evaluation:** Calculates real-time **Precision** and **Recall** by comparing ML predictions against ground-truth labels from the dataset.
- **Continuous Monitoring:** A dedicated **Model Performance** dashboard visualizes accuracy trends and drift recovery.

## 🩺 Observability & Monitoring

The pipeline is equipped with professional monitoring using Prometheus and Grafana.

### 1. Prometheus Metrics
- **Spark Metrics:** Exposes throughput (input/processed rates), latency, and state store statistics via the built-in Prometheus endpoint.
- **JVM Metrics:** Monitors heap usage, GC frequency, and CPU utilization for the Spark cluster.

### 2. Accessing Dashboards
- **System Health:** [http://localhost:3000/d/system-health-spark](http://localhost:3000/d/system-health-spark)
  - View real-time pipeline performance and cluster health.
- **Prometheus UI:** [http://localhost:9090](http://localhost:9090)
  - Query raw metrics and verify scrape targets.

To enable metrics, ensure the `spark-master` and `spark-worker` are started with the `SPARK_METRICS_CONF` environment variable pointing to the mounted `metrics.properties` file.


The system supports two primary modes of operation, configurable via the `PRODUCER_MODE` environment variable.

### 1. Synthetic Mode (Default)
Generates sine-wave based telemetry with configurable noise, sudden spikes (anomalies), and gradual mean shifts (concept drift).

To run:
```bash
cd producer
PRODUCER_MODE=synthetic ANOMALY_PROBABILITY=0.05 DRIFT_ENABLED=true mvn exec:java
```

### 2. Replay Mode (Real Data)
Reads from the `data/raw` directory (e.g., the Kaggle IoT T-Sensor dataset) and publishes to Kafka in binary Avro format at a controlled rate to simulate real-time ingestion, using live timestamps.

**Dataset Setup:**
1. Download a time-series temperature dataset (like the [IoT T-Sensor Dataset](https://www.kaggle.com/)) or use any CSV with a timestamp and temperature column.
2. Place the file at `data/raw/iot_dataset.csv`.
3. Run the producer, configuring the CSV column names if they differ from the defaults (`timestamp` and `temperature`):

```bash
cd producer
# Now requires SCHEMA_REGISTRY_URL
PRODUCER_MODE=replay \
SCHEMA_REGISTRY_URL=http://localhost:8081 \
DATASET_PATH=../data/raw/iot_dataset.csv \
TIMESTAMP_COLUMN="noted_date" \
TEMPERATURE_COLUMN="temp" \
ANOMALY_COLUMN="anomaly" \
REPLAY_SPEED_MULTIPLIER=10.0 \
mvn exec:java
```
*(The `REPLAY_SPEED_MULTIPLIER=10.0` flag tells the producer to sleep for 1/10th of the actual time difference between rows, accelerating the playback while maintaining the chronological pattern. The `ANOMALY_COLUMN` mapping allows you to compare your ML model's predictions against the dataset's ground truth in real-time).*
