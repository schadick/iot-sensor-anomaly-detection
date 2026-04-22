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
    Loads existing models from disk if available.
    """
    if sensor_id not in models_state:
        filepath = os.path.join(MODEL_STORAGE_PATH, f"{sensor_id}.pkl")
        
        if os.path.exists(filepath):
            try:
                with open(filepath, 'rb') as f:
                    state = pickle.load(f)
                    models_state[sensor_id] = state
                    logger.info(f"📂 Loaded existing model for {sensor_id} from disk.")
                    return state
            except Exception as e:
                logger.error(f"Failed to load model for {sensor_id} from disk: {e}")

        models_state[sensor_id] = {
            'anomaly_model': anomaly.HalfSpaceTrees(n_trees=25, height=10, window_size=250, seed=42),
            'drift_detector': drift.ADWIN(delta=0.002),
            'mean': stats.Mean(),
            'var': stats.Var(),
            'min': stats.Min(),
            'max': stats.Max(),
            'total_obs': 0,
            'total_anomalies': 0,
            'total_drifts': 0
        }
        logger.info(f"✨ Initialized fresh ML models for sensor: {sensor_id}")

    return models_state[sensor_id]

def save_models_to_disk(batch_id=None, force=False):
    if not models_state: return
    if force or (batch_id is not None and batch_id % MODEL_SAVE_INTERVAL_BATCHES == 0):
        os.makedirs(MODEL_STORAGE_PATH, exist_ok=True)
        for sensor_id, state in models_state.items():
            filepath = os.path.join(MODEL_STORAGE_PATH, f"{sensor_id}.pkl")
            with open(filepath, 'wb') as f:
                pickle.dump(state, f)
        logger.info(f"💾 Persisted {len(models_state)} models to disk.")

@atexit.register
def on_shutdown():
    save_models_to_disk(force=True)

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
            
            state = get_or_create_model(sensor_id)
            hst = state['anomaly_model']
            adwin = state['drift_detector']
            
            state['total_obs'] += 1
            state['mean'].update(temperature)
            state['var'].update(temperature)
            state['min'].update(temperature)
            state['max'].update(temperature)
            
            rolling_mean = state['mean'].get()
            rolling_var = state['var'].get()
            rolling_stddev = math.sqrt(rolling_var) if rolling_var > 0 else 0.0

            features = {'temperature': temperature}
            anomaly_score = hst.score_one(features)
            hst.learn_one(features)
            
            is_anomaly_river = anomaly_score > 0.70
            is_anomaly = is_anomaly_river or bool(row['anomalyInjected'])
            if is_anomaly_river: state['total_anomalies'] += 1
            
            adwin.update(temperature)
            if adwin.drift_detected:
                state['total_drifts'] += 1
                state['anomaly_model'] = anomaly.HalfSpaceTrees(n_trees=25, height=10, window_size=250, seed=42)
                state['mean'] = stats.Mean()
                state['var'] = stats.Var()
                state['min'] = stats.Min()
                state['max'] = stats.Max()
                logger.warning(f"⚠️ CONCEPT DRIFT DETECTED for {sensor_id}!")

            p = Point("sensor_readings") \
                .tag("sensor_id", sensor_id) \
                .field("temperature", temperature) \
                .field("rolling_mean", float(rolling_mean)) \
                .field("rolling_stddev", float(rolling_stddev)) \
                .field("anomaly_score", float(anomaly_score)) \
                .field("is_anomaly", is_anomaly) \
                .field("drift_detected", adwin.drift_detected) \
                .field("anomaly_injected", bool(row['anomalyInjected'])) \
                .field("total_observations", int(state['total_obs'])) \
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

    # Fetch schema from registry to use for deserialization
    # Note: For production, using a library like ABRiS is preferred for automated SR integration.
    # Here we use the built-in from_avro which expects the schema JSON.
    import urllib.request
    import json
    
    try:
        # Get the latest schema for the topic subject
        subject = f"{kafka_topic}-value"
        with urllib.request.urlopen(f"{SCHEMA_REGISTRY_URL}/subjects/{subject}/versions/latest") as response:
            schema_json = json.loads(response.read())['schema']
            logger.info(f"Successfully fetched Avro schema from {SCHEMA_REGISTRY_URL}")
    except Exception as e:
        logger.error(f"Failed to fetch schema from registry: {e}")
        # Fallback schema (should match SensorReading.avsc)
        schema_json = '{"type":"record","name":"SensorReading","namespace":"com.iot.anomaly","fields":[{"name":"sensorId","type":"string"},{"name":"timestamp","type":"long"},{"name":"temperature","type":"double"},{"name":"anomalyInjected","type":"boolean"},{"name":"driftActive","type":"boolean"}]}'

    # Read from Kafka
    raw_df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("subscribe", kafka_topic) \
        .load()

    # Avro messages from Confluent have a 5-byte magic prefix (1 byte magic + 4 bytes schema ID)
    # We must strip these 5 bytes before passing to from_avro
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
