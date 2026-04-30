# Real-Time IoT Sensor Anomaly Detection Pipeline

![Java](https://img.shields.io/badge/Java-ED8B00?style=for-the-badge&logo=openjdk&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-000?style=for-the-badge&logo=apachekafka)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-FDEE21?style=for-the-badge&logo=apachespark&logoColor=black)
![InfluxDB](https://img.shields.io/badge/InfluxDB-22ADF6?style=for-the-badge&logo=InfluxDB&logoColor=white)
![Grafana](https://img.shields.io/badge/grafana-%23F46800.svg?style=for-the-badge&logo=grafana&logoColor=white)
![Docker](https://img.shields.io/badge/docker-%230db7ed.svg?style=for-the-badge&logo=docker&logoColor=white)

An end-to-end, production-grade streaming data pipeline engineered for detecting anomalies in IoT sensor telemetry using **Spark Structured Streaming** and **Online Machine Learning**.

This project demonstrates a robust, fault-tolerant architecture capable of handling high-velocity data. It bridges the gap between Data Engineering and MLOps by implementing strict data governance, continuous model evaluation, and automated retraining in a live streaming environment.

---

## 🏗 Architecture Overview

```mermaid
graph LR
    subgraph "Data Source (Java)"
        A[Producer] -->|Avro Binary| B[Kafka KRaft]
        A <-->|Register Schema| SR[Schema Registry]
    end

    subgraph "Stream Processing (PySpark)"
        B -->|Consume Avro| C[Spark Streaming]
        C <-->|Fetch Schema| SR
        C -->|Feature Engineering| D[Online ML - River]
        D -->|Anomaly Score| E[Drift Detection - ADWIN]
    end

    subgraph "Storage, MLOps & Observability"
        E -->|Write Metrics| F[(InfluxDB 2.x)]
        F --> G[Grafana Dashboards]
        C -.->|Metrics Scraping| P[Prometheus]
        P --> G
        C -.->|Model State| H[(Local Disk /pkl)]
    end
```

## 🌟 Key Engineering Achievements

This pipeline was built to solve complex, real-world data engineering challenges:

*   **Data Governance (Schema Evolution):** Migrated from raw JSON to **Avro** binary serialization. Integrated the **Confluent Schema Registry** to enforce strict contracts between the Java producer and the PySpark consumer, preventing schema drift from corrupting downstream systems.
*   **Continuous MLOps (Online Learning):** Utilizes the `River` library for true incremental learning. The `HalfSpaceTrees` model updates its understanding of "normal" on every micro-batch without requiring expensive offline retraining.
*   **Automated Retraining (Concept Drift):** Implemented the `ADWIN` drift detection algorithm. When a sensor's baseline permanently shifts (e.g., hardware degradation), the system automatically detects the drift, logs a warning, and resets the ML model and rolling statistics trackers to learn the "new normal."
*   **Real-Time Model Evaluation:** Continuously calculates a **Confusion Matrix** (True Positives, False Alarms, etc.) by comparing the model's predictions against Ground Truth labels from the Kaggle dataset. Visualizes live **Precision and Recall** metrics to statistically prove the AI's accuracy.
*   **Fault Tolerance:** Implemented a stateful persistence layer that serializes ML models to disk (`.pkl`) periodically and on graceful shutdown, allowing Spark to resume exactly where it left off after a container restart.

## 📊 Dashboards & Alerting

The system features three distinct, auto-provisioned Grafana dashboards:

1.  **IoT Sensor Network Overview:** Tracks live temperature trends, rolling statistics, anomaly rates, and overlays model predictions directly onto the data stream.
2.  **Model Performance & ML Accuracy:** The MLOps crown jewel. Visualizes the live Confusion Matrix, tracks Precision/Recall percentages over time, and demonstrates how accuracy recovers after automated drift resets.
3.  **System Health (Spark Pipeline):** Driven by **Prometheus**. Monitors Spark streaming throughput, batch latency, JVM heap usage, and driver CPU metrics.
4.  **Proactive Alerting:** Configured Webhook alerts that fire instantly upon detecting Concept Drift or when a sensor's anomaly rate exceeds 5% in a rolling window.

---

## 🚀 Quickstart Guide

### Prerequisites
- Docker & Docker Compose
- Java 17+ and Maven (to run the producer locally)

### 1. Launch the Infrastructure
Clone the repository, set up your environment variables, and start the stack:
```bash
git clone <repo-url>
cd iot-sensor-anomaly
cp .env.example .env
docker-compose up -d
```
*This spins up Kafka (KRaft), Schema Registry, Spark Master/Worker, Prometheus, InfluxDB, and Grafana.*

### 2. Start the PySpark ML Consumer
Submit the streaming job to the Spark cluster. Note the inclusion of the `spark-avro` package for deserialization:
```bash
docker-compose exec -e HADOOP_USER_NAME=spark spark-master spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.spark:spark-avro_2.12:3.5.0 \
  /opt/bitnami/spark/jobs/anomaly_detection.py
```

### 3. Run the Java Data Producer
The system supports two primary modes, configurable via environment variables:

**Option A: Replay Mode (Real Data)**
Replays historical data (e.g., the [Kaggle IoT T-Sensor Dataset](https://www.kaggle.com/)) in chronological order. It calculates the time delta between rows and sleeps accordingly to simulate a live stream, overwriting historical timestamps with `Instant.now()` so Grafana dashboards render perfectly.

1. Place your dataset at `data/raw/iot_dataset.csv`.
2. Run the producer, mapping the specific columns:
```bash
cd producer
PRODUCER_MODE=replay \
SCHEMA_REGISTRY_URL=http://localhost:8081 \
DATASET_PATH=../data/raw/iot_dataset.csv \
TIMESTAMP_COLUMN="noted_date" \
TEMPERATURE_COLUMN="temp" \
ANOMALY_COLUMN="anomaly" \
REPLAY_SPEED_MULTIPLIER=10.0 \
mvn exec:java
```
*(The `ANOMALY_COLUMN` maps the dataset's ground truth directly into the pipeline, allowing the ML Performance dashboard to calculate real-time Precision and Recall).*

**Option B: Synthetic Mode**
Generates sine-wave based telemetry with configurable Gaussian noise, sudden spikes (anomalies), and gradual mean shifts (concept drift).
```bash
cd producer
PRODUCER_MODE=synthetic \
SCHEMA_REGISTRY_URL=http://localhost:8081 \
ANOMALY_PROBABILITY=0.05 \
DRIFT_ENABLED=true \
mvn exec:java
```

### 4. View the Dashboards
- **Grafana:** `http://localhost:3000` (Default: admin/admin)
- **Prometheus:** `http://localhost:9090`

---

## 🧪 Testing & Reliability

This project includes a comprehensive, decoupled unit testing suite proving the reliability of the core business logic.

- **Java Producer Tests (JUnit 5 + Mockito):** Verifies CSV parsing, fail-fast header validation, and date formatting.
  ```bash
  cd producer && mvn test
  ```
- **Python ML Tests (Pytest + Pytest-Mock):** Verifies online ML scoring, state migration logic, confusion matrix counters, and drift reset behavior in isolation from Spark.
  ```bash
  docker-compose exec -e HADOOP_USER_NAME=spark spark-master python3 -m pytest /opt/bitnami/spark/tests/test_anomaly_detection.py
  ```
