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

1. **Start the Spark Structured Streaming Job:**
   Open a new terminal and submit the PySpark job to the cluster:
   ```bash
   docker-compose exec -e HADOOP_USER_NAME=spark spark-master spark-submit \
     --master spark://spark-master:7077 \
     --conf spark.jars.ivy=/tmp/.ivy \
     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
     /opt/bitnami/spark/jobs/anomaly_detection.py
   ```
   *(Leave this terminal running to monitor Spark logs)*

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
- [ ] **Phase 4:** Online ML implementation with River (HalfSpaceTrees).
- [ ] **Phase 5:** Advanced Drift Detection and Automated Retraining logic.

## 📊 Hybrid Data Strategy

The system supports two primary modes of operation:
1. **Synthetic Mode:** Generates sine-wave based telemetry with configurable noise, sudden spikes (anomalies), and gradual mean shifts (concept drift).
2. **Replay Mode:** Reads from the `data/raw` directory (e.g., Kaggle IoT T-Sensor dataset) and publishes to Kafka at a controlled rate to simulate real-time ingestion.
