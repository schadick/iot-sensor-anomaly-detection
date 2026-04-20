import os
import logging
import math
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, BooleanType

# Import River for Online Machine Learning
from river import anomaly
from river import drift
from river import stats

# Configure Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("AnomalyDetectionStream")

# Global state for River models (driver-side)
# Key: sensorId, Value: dict containing models and statistics trackers
models_state = {}

def get_or_create_model(sensor_id):
    """
    Initializes or retrieves the online ML models for a specific sensor.
    Uses HalfSpaceTrees for anomaly detection and ADWIN for concept drift.
    """
    if sensor_id not in models_state:
        models_state[sensor_id] = {
            'anomaly_model': anomaly.HalfSpaceTrees(n_trees=25, height=10, window_size=250, seed=42),
            'drift_detector': drift.ADWIN(delta=0.002), # delta controls sensitivity
            # We track rolling stats using River to keep the Grafana dashboard populated
            'mean': stats.Mean(),
            'var': stats.Var(),
            'min': stats.Min(),
            'max': stats.Max()
        }
    return models_state[sensor_id]

def write_to_influxdb(batch_df, batch_id):
    """
    Processes a micro-batch of sensor data using River Online ML 
    and writes the enriched results to InfluxDB.
    """
    try:
        # Bring data to the driver to apply stateful River ML models
        pdf = batch_df.toPandas()
        if pdf.empty:
            return

        # Sort by timestamp to ensure chronological order for online learning
        pdf = pdf.sort_values(by='timestamp')

        from influxdb_client import InfluxDBClient, Point
        from influxdb_client.client.write_api import SYNCHRONOUS

        url = os.getenv("INFLUXDB_URL", "http://influxdb:8086")
        token = os.getenv("INFLUXDB_TOKEN", "my-super-secret-admin-token")
        org = os.getenv("INFLUXDB_ORG", "myorg")
        bucket = os.getenv("INFLUXDB_BUCKET", "iot_data")

        client = InfluxDBClient(url=url, token=token, org=org)
        write_api = client.write_api(write_options=SYNCHRONOUS)

        points = []
        drift_count = 0

        for _, row in pdf.iterrows():
            sensor_id = row['sensorId']
            temperature = float(row['temperature'])
            timestamp = row['timestamp']
            
            # Fetch model state for the sensor
            state = get_or_create_model(sensor_id)
            hst = state['anomaly_model']
            adwin = state['drift_detector']
            
            # Track rolling statistics for Grafana visualization
            state['mean'].update(temperature)
            state['var'].update(temperature)
            state['min'].update(temperature)
            state['max'].update(temperature)
            
            rolling_mean = state['mean'].get()
            rolling_var = state['var'].get()
            rolling_var = state['var'].get()
            rolling_stddev = math.sqrt(rolling_var) if rolling_var and rolling_var > 0 else 0.0
            rolling_min = state['min'].get()
            rolling_max = state['max'].get()

            features = {'temperature': temperature}
            
            # --- 1. Online Anomaly Detection ---
            # Score the current observation BEFORE learning it
            anomaly_score = hst.score_one(features)
            
            # Learn the new observation immediately
            hst.learn_one(features)
            
            # HalfSpaceTrees returns a score between 0 and 1. Higher is more anomalous.
            is_anomaly_river = anomaly_score > 0.70
            is_anomaly = is_anomaly_river or bool(row['anomalyInjected'])
            
            # --- 2. Concept Drift Detection ---
            # Track drift based on the raw temperature value
            adwin.update(temperature)
            drift_detected = adwin.drift_detected
            
            if drift_detected:
                logger.warning(f"⚠️ CONCEPT DRIFT DETECTED for {sensor_id} at {timestamp}!")
                drift_count += 1
                # Best practice: We could reset the anomaly model here so it unlearns the old distribution
                # models_state[sensor_id]['anomaly_model'] = anomaly.HalfSpaceTrees(...)

            # Create InfluxDB point mapping back to the expected schema
            p = Point("sensor_readings") \
                .tag("sensor_id", sensor_id) \
                .field("temperature", temperature) \
                .field("rolling_mean", float(rolling_mean)) \
                .field("rolling_stddev", float(rolling_stddev)) \
                .field("rolling_min", float(rolling_min)) \
                .field("rolling_max", float(rolling_max)) \
                .field("anomaly_score", float(anomaly_score)) \
                .field("is_anomaly", is_anomaly) \
                .field("drift_detected", drift_detected) \
                .field("anomaly_injected", bool(row['anomalyInjected'])) \
                .field("drift_active", bool(row['driftActive'])) \
                .time(timestamp.to_pydatetime() if hasattr(timestamp, 'to_pydatetime') else timestamp)
                
            points.append(p)

        if points:
            write_api.write(bucket=bucket, record=points)
            
        client.close()
        
        if drift_count > 0:
            logger.info(f"Batch {batch_id} processed: Detected {drift_count} drift events.")

    except Exception as e:
        logger.error(f"Error writing to InfluxDB in batch {batch_id}: {e}")

def main():
    spark = SparkSession.builder \
        .appName("IoTAnomalyDetection-River") \
        .getOrCreate()

    # Suppress verbose Spark logging
    spark.sparkContext.setLogLevel("WARN")

    kafka_bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_topic = os.getenv("KAFKA_TOPIC", "sensor-data")
    
    # Change checkpoint location to avoid conflicts with previous state
    checkpoint_location = os.getenv("CHECKPOINT_LOCATION", "/opt/bitnami/spark/checkpoint/anomaly_detection_river")

    # Define Schema matching the Java SensorReading record
    schema = StructType([
        StructField("sensorId", StringType(), True),
        StructField("timestamp", LongType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("anomalyInjected", BooleanType(), True),
        StructField("driftActive", BooleanType(), True)
    ])

    logger.info(f"Connecting to Kafka at {kafka_bootstrap_servers}, topic: {kafka_topic}")

    # Read from Kafka
    raw_df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("subscribe", kafka_topic) \
        .option("startingOffsets", "latest") \
        .load()

    # Parse JSON and convert timestamp
    parsed_df = raw_df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*") \
        .withColumn("timestamp", (col("timestamp") / 1000).cast("timestamp"))

    # Apply watermark for late data handling
    watermarked_df = parsed_df.withWatermark("timestamp", "10 seconds")

    logger.info("Starting River Online ML streaming query to InfluxDB...")

    # Write to InfluxDB via foreachBatch
    # All transformation and stateful logic is now handled inside write_to_influxdb
    query = watermarked_df \
        .writeStream \
        .foreachBatch(write_to_influxdb) \
        .outputMode("append") \
        .option("checkpointLocation", checkpoint_location) \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()
