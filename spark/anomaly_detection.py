import os
import logging
import math
import pickle
import atexit
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr
from pyspark.sql.avro.functions import from_avro

# Import River for Online Machine Learning
from river import anomaly
from river import drift
from river import stats

# Configure Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("AnomalyDetectionStream")

MODEL_STORAGE_PATH = os.getenv("MODEL_STORAGE_PATH", "/opt/bitnami/spark/models")
MODEL_SAVE_INTERVAL_BATCHES = int(os.getenv("MODEL_SAVE_INTERVAL_BATCHES", "10"))
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")

# Global state for River models (driver-side)
# Key: sensorId, Value: dict containing models and statistics trackers
models_state = {}

def get_or_create_model(sensor_id):
    """
    Initializes or retrieves the online ML models for a specific sensor.
    Loads existing models from disk if available and handles migration for new fields.
    """
    if sensor_id not in models_state:
        filepath = os.path.join(MODEL_STORAGE_PATH, f"{sensor_id}.pkl")
        
        state = None
        if os.path.exists(filepath):
            try:
                with open(filepath, 'rb') as f:
                    state = pickle.load(f)
                    logger.info(f"📂 Loaded existing model for {sensor_id} from disk.")
            except Exception as e:
                logger.error(f"Failed to load model for {sensor_id} from disk: {e}")

        if state:
            # --- MIGRATION LOGIC ---
            # If the model was saved before Phase 10, it won't have these keys.
            # We ensure they exist to avoid KeyErrors during processing.
            required_keys = {
                'total_obs': 0, 'total_anomalies': 0, 'total_drifts': 0,
                'tp': 0, 'fp': 0, 'fn': 0, 'tn': 0
            }
            for key, default_val in required_keys.items():
                if key not in state:
                    state[key] = default_val
            models_state[sensor_id] = state
            return state

        # Initialize fresh state if no saved state exists
        models_state[sensor_id] = {
            'anomaly_model': anomaly.HalfSpaceTrees(n_trees=25, height=10, window_size=250, seed=42),
            'drift_detector': drift.ADWIN(delta=0.002),
            'mean': stats.Mean(),
            'var': stats.Var(),
            'min': stats.Min(),
            'max': stats.Max(),
            'total_obs': 0,
            'total_anomalies': 0,
            'total_drifts': 0,
            'tp': 0, 'fp': 0, 'fn': 0, 'tn': 0
        }
        logger.info(f"✨ Initialized fresh ML models for sensor: {sensor_id}")

    return models_state[sensor_id]

def save_models_to_disk(batch_id=None, force=False):
    if not models_state: return
    if force or (batch_id is not None and batch_id % MODEL_SAVE_INTERVAL_BATCHES == 0):
        os.makedirs(MODEL_STORAGE_PATH, exist_ok=True)
        for sensor_id, state in models_state.items():
            filepath = os.path.join(MODEL_STORAGE_PATH, f"{sensor_id}.pkl")
            try:
                with open(filepath, 'wb') as f:
                    pickle.dump(state, f)
            except Exception as e:
                logger.error(f"Failed to persist model for {sensor_id}: {e}")
        logger.info(f"💾 Persisted {len(models_state)} models to disk.")

@atexit.register
def on_shutdown():
    logger.info("Graceful shutdown: Saving models to disk...")
    save_models_to_disk(force=True)

def update_model_state(sensor_id, temperature, ground_truth):
    """
    Core ML logic: Update River models, score anomaly, and detect drift.
    Returns (state, is_anomaly, drift_detected, anomaly_score).
    """
    state = get_or_create_model(sensor_id)
    hst = state['anomaly_model']
    adwin = state['drift_detector']
    
    state['total_obs'] += 1
    state['mean'].update(temperature)
    state['var'].update(temperature)
    state['min'].update(temperature)
    state['max'].update(temperature)
    
    features = {'temperature': temperature}
    
    # 1. Anomaly Scoring
    anomaly_score = hst.score_one(features)
    hst.learn_one(features)
    is_anomaly_river = anomaly_score > 0.70
    
    # 2. Confusion Matrix Updates
    if is_anomaly_river and ground_truth:
        state['tp'] += 1
    elif is_anomaly_river and not ground_truth:
        state['fp'] += 1
    elif not is_anomaly_river and ground_truth:
        state['fn'] += 1
    else:
        state['tn'] += 1

    if is_anomaly_river: 
        state['total_anomalies'] += 1
    
    # 3. Drift Detection
    adwin.update(temperature)
    drift_detected = adwin.drift_detected
    
    if drift_detected:
        state['total_drifts'] += 1
        # Reset model and stats trackers to learn the new distribution fresh
        state['anomaly_model'] = anomaly.HalfSpaceTrees(n_trees=25, height=10, window_size=250, seed=42)
        state['mean'] = stats.Mean()
        state['var'] = stats.Var()
        state['min'] = stats.Min()
        state['max'] = stats.Max()
        logger.warning(f"⚠️ CONCEPT DRIFT DETECTED for {sensor_id}! Resetting model and stats.")
        
    return state, is_anomaly_river, drift_detected, anomaly_score

def write_to_influxdb(batch_df, batch_id):
    try:
        pdf = batch_df.toPandas()
        if pdf.empty: return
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
        for _, row in pdf.iterrows():
            sensor_id = row['sensorId']
            temperature = float(row['temperature'])
            timestamp = row['timestamp']
            ground_truth = bool(row['anomalyInjected'])
            
            # Apply decoupled ML logic
            state, is_anomaly, drift_detected, anomaly_score = update_model_state(sensor_id, temperature, ground_truth)
            
            rolling_mean = state['mean'].get()
            rolling_var = state['var'].get()
            rolling_stddev = math.sqrt(rolling_var) if rolling_var and rolling_var > 0 else 0.0

            p = Point("sensor_readings") \
                .tag("sensor_id", sensor_id) \
                .field("temperature", temperature) \
                .field("rolling_mean", float(rolling_mean)) \
                .field("rolling_stddev", float(rolling_stddev)) \
                .field("anomaly_score", float(anomaly_score)) \
                .field("is_anomaly", is_anomaly) \
                .field("drift_detected", drift_detected) \
                .field("anomaly_injected", ground_truth) \
                .field("total_observations", int(state['total_obs'])) \
                .field("tp", int(state['tp'])) \
                .field("fp", int(state['fp'])) \
                .field("fn", int(state['fn'])) \
                .field("tn", int(state['tn'])) \
                .time(timestamp)
            points.append(p)

        if points: write_api.write(bucket=bucket, record=points)
        client.close()
        save_models_to_disk(batch_id=batch_id)
    except Exception as e:
        logger.error(f"Error processing batch {batch_id}: {e}")


def main():
    spark = SparkSession.builder \
        .appName("IoTAnomalyDetection-Avro") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    kafka_bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_topic = os.getenv("KAFKA_TOPIC", "sensor-data")
    checkpoint_location = "/opt/bitnami/spark/checkpoint/anomaly_detection_avro"

    import urllib.request
    import json
    
    try:
        subject = f"{kafka_topic}-value"
        with urllib.request.urlopen(f"{SCHEMA_REGISTRY_URL}/subjects/{subject}/versions/latest") as response:
            schema_json = json.loads(response.read())['schema']
            logger.info(f"Successfully fetched Avro schema from {SCHEMA_REGISTRY_URL}")
    except Exception as e:
        logger.error(f"Failed to fetch schema from registry: {e}")
        schema_json = '{"type":"record","name":"SensorReading","namespace":"com.iot.anomaly","fields":[{"name":"sensorId","type":"string"},{"name":"timestamp","type":"long"},{"name":"temperature","type":"double"},{"name":"anomalyInjected","type":"boolean"},{"name":"driftActive","type":"boolean"}]}'

    raw_df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("subscribe", kafka_topic) \
        .load()

    parsed_df = raw_df.select(
        from_avro(expr("substring(value, 6, length(value)-5)"), schema_json).alias("data")
    ).select("data.*") \
     .withColumn("timestamp", (col("timestamp") / 1000).cast("timestamp"))

    query = parsed_df.withWatermark("timestamp", "10 seconds") \
        .writeStream \
        .foreachBatch(write_to_influxdb) \
        .option("checkpointLocation", checkpoint_location) \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()
