package com.fanout.engine.transform;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for Transformer Factory.
 */
public class TransformerFactoryTest {

    @Test
    public void testGetJsonTransformer() {
        Transformer transformer = TransformerFactory.getTransformer("json");
        assertNotNull(transformer);
        assertEquals("JSON", transformer.getName());
        assertEquals("application/json", transformer.getContentType());
    }

    @Test
    public void testGetXmlTransformer() {
        Transformer transformer = TransformerFactory.getTransformer("xml");
        assertNotNull(transformer);
        assertEquals("XML", transformer.getName());
        assertEquals("application/xml", transformer.getContentType());
    }

    @Test
    public void testGetProtobufTransformer() {
        Transformer transformer = TransformerFactory.getTransformer("protobuf");
        assertNotNull(transformer);
        assertEquals("PROTOBUF", transformer.getName());
    }

    @Test
    public void testGetAvroTransformer() {
        Transformer transformer = TransformerFactory.getTransformer("avro");
        assertNotNull(transformer);
        assertEquals("AVRO", transformer.getName());
    }

    @Test
    public void testCaseSensitivity() {
        Transformer lower = TransformerFactory.getTransformer("json");
        Transformer upper = TransformerFactory.getTransformer("JSON");
        Transformer mixed = TransformerFactory.getTransformer("Json");

        assertNotNull(lower);
        assertNotNull(upper);
        assertNotNull(mixed);
    }

    @Test
    public void testUnknownTransformer() {
        assertThrows(IllegalArgumentException.class, () -> {
            TransformerFactory.getTransformer("unknown");
        });
    }

    @Test
    public void testAvailableFormats() {
        var formats = TransformerFactory.getAvailableFormats();
        assertNotNull(formats);
        assertTrue(formats.contains("json"));
        assertTrue(formats.contains("xml"));
        assertTrue(formats.contains("protobuf"));
        assertTrue(formats.contains("avro"));
    }
}
