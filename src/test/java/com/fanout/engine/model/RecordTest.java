package com.fanout.engine.model;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for Record model.
 */
public class RecordTest {

    @Test
    public void testRecordCreation() {
        Map<String, Object> data = new HashMap<>();
        data.put("name", "John");
        data.put("age", 30);

        Record record = new Record("record-1", data);

        assertEquals("record-1", record.getId());
        assertEquals(2, record.getData().size());
        assertEquals("John", record.get("name"));
        assertEquals(30, record.get("age"));
        assertEquals(0, record.getRetryCount());
    }

    @Test
    public void testRecordImmutability() {
        Map<String, Object> data = new HashMap<>();
        data.put("name", "John");

        Record record = new Record("record-1", data);
        
        // Modify original map
        data.put("name", "Jane");
        data.put("newField", "value");

        // Record should not be affected
        assertEquals("John", record.get("name"));
        assertNull(record.get("newField"));
    }

    @Test
    public void testRecordRetry() {
        Map<String, Object> data = new HashMap<>();
        data.put("name", "John");

        Record record1 = new Record("record-1", data);
        Record record2 = record1.withIncrementedRetry();
        Record record3 = record2.withIncrementedRetry();

        assertEquals(0, record1.getRetryCount());
        assertEquals(1, record2.getRetryCount());
        assertEquals(2, record3.getRetryCount());
        
        // Original record unchanged
        assertEquals(0, record1.getRetryCount());
    }

    @Test
    public void testRecordEquality() {
        Map<String, Object> data1 = new HashMap<>();
        data1.put("name", "John");

        Map<String, Object> data2 = new HashMap<>();
        data2.put("name", "Jane");

        Record record1 = new Record("record-1", data1);
        Record record2 = new Record("record-1", data2);
        Record record3 = new Record("record-2", data1);

        // Equality based on ID
        assertEquals(record1, record2);
        assertNotEquals(record1, record3);
    }

    @Test
    public void testRecordTimestamp() {
        Map<String, Object> data = new HashMap<>();
        data.put("name", "John");

        long beforeCreate = System.currentTimeMillis();
        Record record = new Record("record-1", data);
        long afterCreate = System.currentTimeMillis();

        assertTrue(record.getTimestamp() >= beforeCreate);
        assertTrue(record.getTimestamp() <= afterCreate);
    }

    @Test
    public void testRecordNullValidation() {
        Map<String, Object> data = new HashMap<>();
        data.put("name", "John");

        assertThrows(NullPointerException.class, () -> {
            new Record(null, data);
        });

        assertThrows(NullPointerException.class, () -> {
            new Record("record-1", null);
        });
    }
}
