package com.iot.anomaly;

import org.apache.kafka.clients.producer.KafkaProducer;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Interface for generating and publishing IoT sensor data to Kafka.
 */
public interface DataGenerator {
    /**
     * Start generating and publishing data.
     * @param producer The configured Kafka Producer (using Object for Avro support)
     * @param running AtomicBoolean flag to control the generation loop
     */
    void run(KafkaProducer<String, Object> producer, AtomicBoolean running);
}
