package com.iot.anomaly;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;

public class SyntheticDataGenerator implements DataGenerator {
    private static final Logger logger = LoggerFactory.getLogger(SyntheticDataGenerator.class);
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Random random = new Random();

    private final String topic;
    private final String sensorId;
    private final double baseFrequency;
    private final double noiseLevel;
    private final double anomalyProbability;
    private final boolean driftEnabled;
    private final double driftRate;

    public SyntheticDataGenerator(String topic, String sensorId, double baseFrequency, double noiseLevel, double anomalyProbability, boolean driftEnabled, double driftRate) {
        this.topic = topic;
        this.sensorId = sensorId;
        this.baseFrequency = baseFrequency;
        this.noiseLevel = noiseLevel;
        this.anomalyProbability = anomalyProbability;
        this.driftEnabled = driftEnabled;
        this.driftRate = driftRate;
    }

    @Override
    public void run(KafkaProducer<String, String> producer, AtomicBoolean running) {
        logger.info("Initializing synthetic data generation...");
        logger.info("Target Kafka Topic: {}", topic);
        
        long step = 0;
        double currentDrift = 0.0;
        double baseTemperature = 22.0;

        while (running.get()) {
            try {
                double sineComponent = 5.0 * Math.sin(2 * Math.PI * baseFrequency * (step / 3600.0));
                double noiseComponent = random.nextGaussian() * noiseLevel;
                
                if (driftEnabled) {
                    currentDrift += driftRate;
                }
                
                boolean isAnomaly = random.nextDouble() < anomalyProbability;
                double anomalyComponent = isAnomaly ? (random.nextBoolean() ? 15.0 : -15.0) : 0.0;

                double finalTemperature = baseTemperature + sineComponent + noiseComponent + currentDrift + anomalyComponent;
                
                SensorReading reading = new SensorReading(
                        sensorId,
                        Instant.now().toEpochMilli(),
                        finalTemperature,
                        isAnomaly,
                        driftEnabled
                );

                String jsonValue = objectMapper.writeValueAsString(reading);
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, sensorId, jsonValue);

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
}
