package com.iot.anomaly;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Main entry point for the IoT Sensor Data Producer.
 * Supports both Synthetic generation and Replay of real-world datasets.
 */
public class SensorProducer {
    private static final Logger logger = LoggerFactory.getLogger(SensorProducer.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private static final Random random = new Random();
    private static final AtomicBoolean running = new AtomicBoolean(true);

    // Configuration Variables
    private static final String MODE = getEnv("PRODUCER_MODE", "synthetic");
    private static final String BOOTSTRAP_SERVERS = getEnv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092");
    private static final String TOPIC = getEnv("KAFKA_TOPIC", "sensor-data");
    private static final String SENSOR_ID = getEnv("SENSOR_ID", "temp-sensor-01");
    
    // Synthetic Data Variables
    private static final double BASE_FREQUENCY = Double.parseDouble(getEnv("BASE_FREQUENCY", "0.5")); // cycles per hour
    private static final double NOISE_LEVEL = Double.parseDouble(getEnv("NOISE_LEVEL", "0.5"));
    private static final double ANOMALY_PROBABILITY = Double.parseDouble(getEnv("ANOMALY_PROBABILITY", "0.03"));
    private static final boolean DRIFT_ENABLED = Boolean.parseBoolean(getEnv("DRIFT_ENABLED", "false"));
    private static final double DRIFT_RATE = Double.parseDouble(getEnv("DRIFT_RATE", "0.001"));

    /**
     * Data Model for Sensor Readings.
     * Maps perfectly to Jackson JSON serialization.
     */
    public record SensorReading(
            String sensorId,
            long timestamp,
            double temperature,
            boolean anomalyInjected,
            boolean driftActive
    ) {}

    public static void main(String[] args) {
        logger.info("Starting IoT Sensor Producer...");
        logger.info("Operating in [{}] mode", MODE);

        // Setup Kafka Producer
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        
        // Reliability settings
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        // Graceful Shutdown Hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down producer...");
            running.set(false);
            producer.close();
            logger.info("Producer closed gracefully.");
        }));

        if ("synthetic".equalsIgnoreCase(MODE)) {
            runSyntheticMode(producer);
        } else {
            runReplayMode();
        }
    }

    private static void runSyntheticMode(KafkaProducer<String, String> producer) {
        logger.info("Initializing synthetic data generation...");
        logger.info("Target Kafka Topic: {}", TOPIC);
        
        long step = 0;
        double currentDrift = 0.0;
        double baseTemperature = 22.0; // Starting baseline temp

        while (running.get()) {
            try {
                // 1. Calculate base value using a Sine Wave
                // Base Frequency determines how fast the sine wave oscillates
                // step / 3600.0 simulates seconds moving through an hour
                double sineComponent = 5.0 * Math.sin(2 * Math.PI * BASE_FREQUENCY * (step / 3600.0));
                
                // 2. Add Gaussian noise
                double noiseComponent = random.nextGaussian() * NOISE_LEVEL;
                
                // 3. Apply Drift if enabled
                if (DRIFT_ENABLED) {
                    currentDrift += DRIFT_RATE;
                }
                
                // 4. Inject Anomaly based on probability
                boolean isAnomaly = random.nextDouble() < ANOMALY_PROBABILITY;
                double anomalyComponent = isAnomaly ? (random.nextBoolean() ? 15.0 : -15.0) : 0.0;

                // 5. Compute Final Value
                double finalTemperature = baseTemperature + sineComponent + noiseComponent + currentDrift + anomalyComponent;
                
                // Create reading
                SensorReading reading = new SensorReading(
                        SENSOR_ID,
                        Instant.now().toEpochMilli(),
                        finalTemperature,
                        isAnomaly,
                        DRIFT_ENABLED
                );

                // Serialize and Send
                String jsonValue = objectMapper.writeValueAsString(reading);
                ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, SENSOR_ID, jsonValue);

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        logger.error("Failed to send message: {}", exception.getMessage());
                    } else {
                        logger.debug("Sent record to topic {} partition {} @ offset {}",
                                metadata.topic(), metadata.partition(), metadata.offset());
                    }
                });

                if (isAnomaly) {
                    logger.warn("Injected Anomaly! Generated value: {}", String.format("%.2f", finalTemperature));
                } else if (step % 10 == 0) {
                    // Log periodically to avoid flooding console, but show progression
                    logger.info("Generated value: {}", String.format("%.2f", finalTemperature));
                }

                step++;
                Thread.sleep(1000); // Generate 1 reading per second
                
            } catch (InterruptedException e) {
                logger.warn("Producer thread interrupted");
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                logger.error("Error generating/sending message", e);
            }
        }
    }

    private static void runReplayMode() {
        logger.info("Initializing data replay mode...");
        logger.warn("Replay mode not yet implemented. Please set PRODUCER_MODE=synthetic to generate data.");
        // Placeholder for future CSV reading and playback logic
        while (running.get()) {
            try {
                Thread.sleep(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static String getEnv(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value != null && !value.trim().isEmpty()) ? value : defaultValue;
    }
}
