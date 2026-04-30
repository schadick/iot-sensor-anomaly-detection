package com.iot.anomaly;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.*;

class ReplayDataGeneratorTest {

    private ReplayDataGenerator generator;

    @BeforeEach
    void setUp() {
        // Initialize generator with standard column names for testing
        generator = new ReplayDataGenerator(
            "test-topic", 
            "test-sensor", 
            "dummy.csv", 
            1.0, 
            false, 
            "timestamp", 
            "temperature", 
            "sensor_id", 
            "anomaly"
        );
    }

    @Test
    void testParseAndValidateHeader_Success() {
        String header = "timestamp,temperature,sensor_id,anomaly";
        int[] indices = generator.parseAndValidateHeader(header);
        
        assertEquals(0, indices[0], "Timestamp should be at index 0");
        assertEquals(1, indices[1], "Temperature should be at index 1");
        assertEquals(2, indices[2], "SensorID should be at index 2");
        assertEquals(3, indices[3], "Anomaly should be at index 3");
    }

    @Test
    void testParseAndValidateHeader_MissingTemperature_ThrowsException() {
        String header = "timestamp,humidity,sensor_id";
        
        Exception exception = assertThrows(IllegalArgumentException.class, () -> {
            generator.parseAndValidateHeader(header);
        });
        
        assertTrue(exception.getMessage().contains("Required column 'temperature' not found"));
    }

    @Test
    void testParseAndValidateHeader_MissingOptionalColumns() {
        String header = "temperature"; // Only required column
        int[] indices = generator.parseAndValidateHeader(header);
        
        assertEquals(-1, indices[0], "Timestamp should be -1");
        assertEquals(0, indices[1], "Temperature should be at index 0");
        assertEquals(-1, indices[2], "SensorID should be -1");
        assertEquals(-1, indices[3], "Anomaly should be -1");
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "11-12-2018 08:30",
        "2018-12-11T08:30:00",
        "2018-12-11 08:30:00"
    })
    void testParseDateToMillis_ValidFormats(String dateStr) {
        long millis = generator.parseDateToMillis(dateStr);
        assertTrue(millis > 0, "Should successfully parse " + dateStr);
    }

    @Test
    void testParseDateToMillis_InvalidFormat_ReturnsNegativeOne() {
        long millis = generator.parseDateToMillis("invalid-date");
        assertEquals(-1, millis);
    }
}
