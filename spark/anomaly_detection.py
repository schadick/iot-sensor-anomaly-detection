import os
import logging
import math
import pickle
import atexit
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

MODEL_STORAGE_PATH = os.getenv("MODEL_STORAGE_PATH", "/opt/bitnami/spark/models")
MODEL_SAVE_INTERVAL_BATCHES = int(os.getenv("MODEL_SAVE_INTERVAL_BATCHES", "10"))

# Global state for River models (driver-side)
# Key: sensorId, Value: dict containing models and statistics trackers
models_state = {}

def get_or_create_model(sensor_id):
    """
    Initializes or retrieves the online ML models for a specific sensor.
    Uses HalfSpaceTrees for anomaly detection and ADWIN for concept drift.
    Loads existing models from disk if available.
    """
    if sensor_id not in models_state:
        filepath = os.path.join(MODEL_STORAGE_PATH, f"{sensor_id}.pkl")
        
        # Attempt to load an existing model from disk
        if os.path.exists(filepath):
            try:
                with open(filepath, 'rb') as f:
                    state = pickle.load(f)
                    models_state[sensor_id] = state
                    logger.info(f"📂 Loaded existing model for {sensor_id} from disk.")
                    return state
            except Exception as e:
                logger.error(f"Failed to load model for {sensor_id} from disk: {e}. Falling back to fresh initialization.")

        # Initialize fresh models if no saved state exists
        models_state[sensor_id] = {
            'anomaly_model': anomaly.HalfSpaceTrees(n_trees=25, height=10, window_size=250, seed=42),
            'drift_detector': drift.ADWIN(delta=0.002), # delta controls sensitivity
            # We track rolling stats using River to keep the Grafana dashboard populated
            'mean': stats.Mean(),
            'var': stats.Var(),
            'min': stats.Min(),
            'max': stats.Max(),
            # Model performance tracking counters
            'total_obs': 0,
            'total_anomalies': 0,
            'total_drifts': 0
        }
        logger.info(f"✨ Initialized fresh ML models for new sensor: {sensor_id}")

    return models_state[sensor_id]

def save_models_to_disk(batch_id=None, force=False):
    """
    Persists the current state of all models to disk using Pickle.
    Only executes periodically (every MODEL_SAVE_INTERVAL_BATCHES) unless forced.
    """
    if not models_state:
        return
        
    if force or (batch_id is not None and batch_id % MODEL_SAVE_INTERVAL_BATCHES == 0):
        os.makedirs(MODEL_STORAGE_PATH, exist_ok=True)
        for sensor_id, state in models_state.items():
            filepath = os.path.join(MODEL_STORAGE_PATH, f"{sensor_id}.pkl")
            try:
                with open(filepath, 'wb') as f:
                    pickle.dump(state, f)
            except Exception as e:
                logger.error(f"Failed to persist model for {sensor_id} to disk: {e}")
                
        logger.info(f"💾 Persisted {len(models_state)} models to disk (Batch {batch_id if batch_id is not None else 'Shutdown'}).")

# Register the atexit handler to attempt to gracefully save models if the process stops
@atexit.register
def on_shutdown():
    logger.info("Shutdown signal received. Attempting graceful model persistence...")
    save_models_to_disk(force=True)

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
        drift_count_in_batch = 0

        for _, row in pdf.iterrows():
            sensor_id = row['sensorId']
            temperature = float(row['temperature'])
            timestamp = row['timestamp']
            
            # Fetch model state for the sensor
            state = get_or_create_model(sensor_id)
            hst = state['anomaly_model']
            adwin = state['drift_detector']
            
            state['total_obs'] += 1
            
            # Track rolling statistics for Grafana visualization
            state['mean'].update(temperature)
            state['var'].update(temperature)
            state['min'].update(temperature)
            state['max'].update(temperature)
            
            rolling_mean = state['mean'].get()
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
            
            if is_anomaly_river:
                state['total_anomalies'] += 1
            
            # --- 2. Advanced Concept Drift Detection & Handling ---
            # Track drift based on the raw temperature value
            adwin.update(temperature)
            drift_detected = adwin.drift_detected
            
            if drift_detected:
                state['total_drifts'] += 1
                drift_count_in_batch += 1
                logger.warning(f"⚠️ CONCEPT DRIFT DETECTED for {sensor_id} at {timestamp}!")
                
                # REASONING FOR RESET:
                # When drift occurs, the baseline distribution (e.g., mean temp) has fundamentally changed.
                # If we don't reset the anomaly model, it will continuously flag the "new normal" as an anomaly.
                # Furthermore, if we don't reset the stats trackers, our rolling mean/variance will be forever 
                # skewed by the old distribution.
                # Therefore, we completely re-initialize the models for this sensor to learn the "new normal" fresh.
                
                state['anomaly_model'] = anomaly.HalfSpaceTrees(n_trees=25, height=10, window_size=250, seed=42)
                state['mean'] = stats.Mean()
                state['var'] = stats.Var()
                state['min'] = stats.Min()
                state['max'] = stats.Max()
                # (We do not reset the drift detector itself, nor the performance counters)
                
                logger.info(f"♻️ Anomaly model and stats trackers reset for {sensor_id} to learn the new distribution.")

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
                .field("total_observations", int(state['total_obs'])) \
                .field("total_anomalies_flagged", int(state['total_anomalies'])) \
                .field("total_drift_events", int(state['total_drifts'])) \
                .time(timestamp.to_pydatetime() if hasattr(timestamp, 'to_pydatetime') else timestamp)
                
            points.append(p)

        if points:
            write_api.write(bucket=bucket, record=points)
            
        client.close()
        
        if drift_count_in_batch > 0:
            logger.info(f"Batch {batch_id} processed: Detected {drift_count_in_batch} drift events.")
            
        # Execute periodic model persistence
        save_models_to_disk(batch_id=batch_id)

    except Exception as e:
        logger.error(f"Error processing/writing batch {batch_id}: {e}")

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
    logger.info(f"Models will be persisted to: {MODEL_STORAGE_PATH} every {MODEL_SAVE_INTERVAL_BATCHES} batches.")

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
