package com.iot.anomaly;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Main entry point for the IoT Sensor Data Producer.
 * Supports both Synthetic generation and Replay of real-world datasets.
 * Now integrated with Avro and Confluent Schema Registry.
 */
public class SensorProducer {
    private static final Logger logger = LoggerFactory.getLogger(SensorProducer.class);
    private static final AtomicBoolean running = new AtomicBoolean(true);

    // Common Configuration Variables
    private static final String MODE = getEnv("PRODUCER_MODE", "synthetic");
    private static final String BOOTSTRAP_SERVERS = getEnv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092");
    private static final String TOPIC = getEnv("KAFKA_TOPIC", "sensor-data");
    private static final String SENSOR_ID = getEnv("SENSOR_ID", "temp-sensor-01");
    private static final String SCHEMA_REGISTRY_URL = getEnv("SCHEMA_REGISTRY_URL", "http://localhost:8081");

    public static void main(String[] args) {
        logger.info("Starting IoT Sensor Producer (Avro Mode)...");
        logger.info("Operating in [{}] mode", MODE);

        // Setup Kafka Producer
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        
        // Use KafkaAvroSerializer for values
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.put("schema.registry.url", SCHEMA_REGISTRY_URL);
        
        // Reliability settings
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);

        // Using Object as the value type for Avro compatibility
        KafkaProducer<String, Object> producer = new KafkaProducer<>(props);

        // Graceful Shutdown Hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down producer...");
            running.set(false);
            producer.close();
            logger.info("Producer closed gracefully.");
        }));

        DataGenerator generator;

        if ("synthetic".equalsIgnoreCase(MODE)) {
            double baseFrequency = Double.parseDouble(getEnv("BASE_FREQUENCY", "0.5"));
            double noiseLevel = Double.parseDouble(getEnv("NOISE_LEVEL", "0.5"));
            double anomalyProbability = Double.parseDouble(getEnv("ANOMALY_PROBABILITY", "0.03"));
            boolean driftEnabled = Boolean.parseBoolean(getEnv("DRIFT_ENABLED", "false"));
            double driftRate = Double.parseDouble(getEnv("DRIFT_RATE", "0.001"));
            
            generator = new SyntheticDataGenerator(TOPIC, SENSOR_ID, baseFrequency, noiseLevel, anomalyProbability, driftEnabled, driftRate);
        } else {
            String datasetPath = getEnv("DATASET_PATH", "../data/raw/iot_dataset.csv");
            double replaySpeedMultiplier = Double.parseDouble(getEnv("REPLAY_SPEED_MULTIPLIER", "1.0"));
            boolean replayLoop = Boolean.parseBoolean(getEnv("REPLAY_LOOP", "true"));
            
            String timestampColumn = getEnv("TIMESTAMP_COLUMN", "timestamp");
            String temperatureColumn = getEnv("TEMPERATURE_COLUMN", "temperature");
            String sensorIdColumn = getEnv("SENSOR_ID_COLUMN", null); // Optional
            String anomalyColumn = getEnv("ANOMALY_COLUMN", null); // Optional Ground Truth
            
            generator = new ReplayDataGenerator(TOPIC, SENSOR_ID, datasetPath, replaySpeedMultiplier, replayLoop, 
                    timestampColumn, temperatureColumn, sensorIdColumn, anomalyColumn);
        }
        
        generator.run(producer, running);
    }

    private static String getEnv(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value != null && !value.trim().isEmpty()) ? value : defaultValue;
    }
}
