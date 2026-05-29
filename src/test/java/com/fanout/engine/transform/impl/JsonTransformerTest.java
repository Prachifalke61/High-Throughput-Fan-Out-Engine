package com.fanout.engine.transform.impl;

import com.fanout.engine.model.Record;
import com.fanout.engine.transform.Transformer;
import com.fanout.engine.transform.TransformationException;
import com.google.gson.Gson;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for JSON transformer.
 */
public class JsonTransformerTest {
    private Transformer transformer;
    private Gson gson;

    @BeforeEach
    public void setUp() {
        transformer = new JsonTransformer();
        gson = new Gson();
    }

    @Test
    public void testTransformSimpleRecord() throws TransformationException {
        Map<String, Object> data = new HashMap<>();
        data.put("name", "John Doe");
        data.put("email", "john@example.com");
        data.put("amount", 100.50);

        Record record = new Record("test-1", data);
        byte[] result = transformer.transform(record);

        assertNotNull(result);
        assertTrue(result.length > 0);

        String json = new String(result, java.nio.charset.StandardCharsets.UTF_8);
        Map<String, Object> parsed = gson.fromJson(json, Map.class);
        assertEquals("test-1", parsed.get("_id"));
        assertEquals("John Doe", parsed.get("name"));
    }

    @Test
    public void testContentType() {
        assertEquals("application/json", transformer.getContentType());
    }

    @Test
    public void testGetName() {
        assertEquals("JSON", transformer.getName());
    }

    @Test
    public void testTransformNullValues() throws TransformationException {
        Map<String, Object> data = new HashMap<>();
        data.put("name", "John");
        data.put("middleName", null);
        data.put("email", "john@example.com");

        Record record = new Record("test-2", data);
        byte[] result = transformer.transform(record);

        assertNotNull(result);
        assertTrue(result.length > 0);
    }
}
