package com.iot.anomaly;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Data Model for Sensor Readings.
 * Maps perfectly to Jackson JSON serialization.
 */
public record SensorReading(
        @JsonProperty("sensorId") String sensorId,
        @JsonProperty("timestamp") long timestamp,
        @JsonProperty("temperature") double temperature,
        @JsonProperty("anomalyInjected") boolean anomalyInjected,
        @JsonProperty("driftActive") boolean driftActive
) {}
