package com.iot.anomaly;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.FileNotFoundException;
import java.io.FileReader;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.concurrent.atomic.AtomicBoolean;

public class ReplayDataGenerator implements DataGenerator {
    private static final Logger logger = LoggerFactory.getLogger(ReplayDataGenerator.class);

    private final String topic;
    private final String globalSensorId;
    private final String datasetPath;
    private final double replaySpeedMultiplier;
    private final boolean replayLoop;
    
    private final String timestampColumn;
    private final String temperatureColumn;
    private final String sensorIdColumn; // Optional
    private final String anomalyColumn;  // Optional Ground Truth
    
    // Common Kaggle Date Format: DD-MM-YYYY HH:MM
    private static final DateTimeFormatter[] DATE_FORMATTERS = {
        DateTimeFormatter.ofPattern("dd-MM-yyyy HH:mm"),
        DateTimeFormatter.ISO_DATE_TIME,
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
    };

    public ReplayDataGenerator(String topic, String sensorId, String datasetPath, 
                               double replaySpeedMultiplier, boolean replayLoop,
                               String timestampColumn, String temperatureColumn, 
                               String sensorIdColumn, String anomalyColumn) {
        this.topic = topic;
        this.globalSensorId = sensorId;
        this.datasetPath = datasetPath;
        this.replaySpeedMultiplier = replaySpeedMultiplier <= 0 ? 1.0 : replaySpeedMultiplier;
        this.replayLoop = replayLoop;
        
        this.timestampColumn = timestampColumn != null ? timestampColumn.trim() : "timestamp";
        this.temperatureColumn = temperatureColumn != null ? temperatureColumn.trim() : "temperature";
        this.sensorIdColumn = sensorIdColumn != null ? sensorIdColumn.trim() : null;
        this.anomalyColumn = anomalyColumn != null ? anomalyColumn.trim() : null;
    }

    @Override
    public void run(KafkaProducer<String, Object> producer, AtomicBoolean running) {
        logger.info("Initializing Kaggle Replay data generation (Avro)...");
        logger.info("Active Configuration:");
        logger.info(" - Target Kafka Topic: {}", topic);
        logger.info(" - Dataset Path: {}", datasetPath);
        logger.info(" - Replay Speed: {}x", replaySpeedMultiplier);
        logger.info(" - Replay Loop: {}", replayLoop);
        logger.info(" - Timestamp Column: '{}'", timestampColumn);
        logger.info(" - Temperature Column: '{}'", temperatureColumn);
        logger.info(" - Sensor ID Column: {}", sensorIdColumn != null ? "'" + sensorIdColumn + "'" : "Not configured (using global: " + globalSensorId + ")");
        logger.info(" - Anomaly (Ground Truth) Column: {}", anomalyColumn != null ? "'" + anomalyColumn + "'" : "Not configured");
        
        do {
            logger.info("Starting (or restarting) dataset read...");
            try (BufferedReader br = new BufferedReader(new FileReader(datasetPath))) {
                
                // Read and validate the header row (Fail Fast)
                String headerLine = br.readLine();
                if (headerLine == null) {
                    throw new IllegalStateException("Dataset file is empty.");
                }
                
                int[] colIndices = parseAndValidateHeader(headerLine);
                int timestampColIdx = colIndices[0];
                int tempColIdx = colIndices[1];
                int sensorIdColIdx = colIndices[2];
                int anomalyColIdx = colIndices[3];

                long previousEventTimeMillis = -1;
                long linesReplayed = 0;
                String line;

                while (running.get() && (line = br.readLine()) != null) {
                    String[] parts = line.split(",");
                    
                    // Skip malformed rows safely
                    if (parts.length <= tempColIdx || (timestampColIdx != -1 && parts.length <= timestampColIdx)) {
                        logger.warn("Skipping malformed row (not enough columns): {}", line);
                        continue; 
                    }

                    double temperature;
                    try {
                        temperature = Double.parseDouble(parts[tempColIdx].trim());
                    } catch (NumberFormatException e) {
                        logger.warn("Skipping row due to invalid temperature format: {}", line);
                        continue; 
                    }

                    long currentEventTimeMillis = -1;
                    if (timestampColIdx != -1) {
                        currentEventTimeMillis = parseDateToMillis(parts[timestampColIdx].trim());
                        if (currentEventTimeMillis == -1) {
                            logger.warn("Skipping row due to unparseable timestamp: {}", parts[timestampColIdx].trim());
                            continue;
                        }
                    }

                    // Calculate realistic delay based on chronological distance between rows
                    if (currentEventTimeMillis != -1) {
                        if (previousEventTimeMillis != -1) {
                            long timeDeltaMillis = currentEventTimeMillis - previousEventTimeMillis;
                            if (timeDeltaMillis > 0) {
                                long sleepTimeMillis = (long) (timeDeltaMillis / replaySpeedMultiplier);
                                
                                // Cap incredibly long sleeps (e.g. gaps in Kaggle data > 1 hour)
                                if (sleepTimeMillis > 10000) {
                                    logger.warn("Capping long dataset sleep of {}ms to 5000ms", sleepTimeMillis);
                                    sleepTimeMillis = 5000;
                                }
                                
                                if (sleepTimeMillis > 0) {
                                    Thread.sleep(sleepTimeMillis);
                                }
                            }
                        }
                        previousEventTimeMillis = currentEventTimeMillis;
                    } else {
                        // Fallback if no timestamps exist: sleep based on a flat 1 second / multiplier
                        Thread.sleep((long)(1000 / replaySpeedMultiplier));
                    }

                    // Determine which sensor ID to use for this reading
                    String currentSensorId = globalSensorId;
                    if (sensorIdColIdx != -1 && parts.length > sensorIdColIdx) {
                        String parsedId = parts[sensorIdColIdx].trim();
                        if (!parsedId.isEmpty()) {
                            currentSensorId = parsedId;
                        }
                    }
                    
                    // Parse Ground Truth Anomaly if configured
                    boolean anomalyInjected = false;
                    if (anomalyColIdx != -1 && parts.length > anomalyColIdx) {
                        String val = parts[anomalyColIdx].trim().toLowerCase();
                        anomalyInjected = val.equals("1") || val.equals("true") || val.equals("yes") || val.equals("anomaly");
                    }

                    // --- TIMESTAMP MANIPULATION EXPLANATION ---
                    // We purposefully overwrite the dataset's original historical timestamp with `Instant.now()`.
                    // This tricks downstream systems (Spark Structured Streaming watermarks and Grafana dashboards)
                    // into treating this old dataset as a live, real-time data stream happening right now.
                    long liveTimestamp = Instant.now().toEpochMilli();

                    // Using Avro-generated class and builder
                    SensorReading reading = SensorReading.newBuilder()
                            .setSensorId(currentSensorId)
                            .setTimestamp(liveTimestamp)
                            .setTemperature(temperature)
                            .setAnomalyInjected(anomalyInjected)
                            .setDriftActive(false)
                            .build();

                    ProducerRecord<String, Object> record = new ProducerRecord<>(topic, currentSensorId, reading);

                    producer.send(record, (metadata, exception) -> {
                        if (exception != null) {
                            logger.error("Failed to send message: {}", exception.getMessage());
                        }
                    });

                    linesReplayed++;
                    if (linesReplayed % 100 == 0) {
                        logger.info("Replayed {} records. Last temp: {}", linesReplayed, String.format("%.2f", temperature));
                    }
                }
                
                logger.info("Finished reading dataset. Total records replayed: {}", linesReplayed);
                
            } catch (FileNotFoundException e) {
                logger.error("Replay dataset file not found at: {}. Please ensure the CSV dataset is placed there.", datasetPath);
                // We halt execution entirely since the required file is missing
                throw new RuntimeException("Missing CSV dataset for replay mode.", e);
            } catch (IllegalStateException | IllegalArgumentException e) {
                logger.error("Dataset validation failed: {}", e.getMessage());
                throw new RuntimeException("Invalid dataset configuration.", e);
            } catch (InterruptedException e) {
                logger.warn("Producer thread interrupted during replay.");
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                logger.error("Unexpected error during data replay", e);
                break; // Exit on critical error
            }
            
            if (running.get() && replayLoop) {
                logger.info("REPLAY_LOOP is true. Restarting dataset...");
            }
            
        } while (running.get() && replayLoop);
    }
    
    /**
     * Parses the CSV header and strictly validates the presence of configured columns.
     * Fails fast if required columns are not found.
     *
     * @param headerLine The raw header string from the CSV
     * @return Array of indices: [timestampIndex, temperatureIndex, sensorIdIndex, anomalyIndex]
     */
    protected int[] parseAndValidateHeader(String headerLine) {
        String[] headers = headerLine.split(",");
        int timestampColIdx = -1;
        int tempColIdx = -1;
        int sensorIdColIdx = -1;
        int anomalyColIdx = -1;
        
        for (int i = 0; i < headers.length; i++) {
            String h = headers[i].trim();
            // Perform exact, case-insensitive matches against configured column names
            if (h.equalsIgnoreCase(timestampColumn)) timestampColIdx = i;
            if (h.equalsIgnoreCase(temperatureColumn)) tempColIdx = i;
            if (sensorIdColumn != null && h.equalsIgnoreCase(sensorIdColumn)) sensorIdColIdx = i;
            if (anomalyColumn != null && h.equalsIgnoreCase(anomalyColumn)) anomalyColIdx = i;
        }
        
        if (tempColIdx == -1) {
            throw new IllegalArgumentException(String.format(
                "Required column '%s' not found in CSV header. Available columns: %s", 
                temperatureColumn, headerLine
            ));
        }
        
        if (timestampColIdx == -1) {
            logger.warn("Timestamp column '{}' not found in CSV. Falling back to a flat 1-second delay between records.", timestampColumn);
        }
        
        return new int[]{timestampColIdx, tempColIdx, sensorIdColIdx, anomalyColIdx};
    }
    
    protected long parseDateToMillis(String dateStr) {
        for (DateTimeFormatter formatter : DATE_FORMATTERS) {
            try {
                LocalDateTime ldt = LocalDateTime.parse(dateStr, formatter);
                return ldt.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
            } catch (DateTimeParseException ignored) {
                // Try next formatter
            }
        }
        return -1;
    }
}
