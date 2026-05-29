package com.fanout.engine.transform;


import com.fanout.engine.transform.impl.AvroTransformer;
import com.fanout.engine.transform.impl.JsonTransformer;
import com.fanout.engine.transform.impl.ProtobufTransformer;
import com.fanout.engine.transform.impl.XmlTransformer;

import java.util.HashMap;
import java.util.Map;

/**
 * Factory for creating Transformer instances.
 * Implements the Factory pattern for extensibility.
 */
public class TransformerFactory {
    private static final Map<String, Transformer> TRANSFORMERS = new HashMap<>();

    static {
        // Initialize all available transformers
        TRANSFORMERS.put("json", new JsonTransformer());
        TRANSFORMERS.put("protobuf", new ProtobufTransformer());
        TRANSFORMERS.put("xml", new XmlTransformer());
        TRANSFORMERS.put("avro", new AvroTransformer());
    }

    /**
     * Get a transformer by name.
     *
     * @param format the transformation format (json, protobuf, xml, avro)
     * @return the transformer instance
     * @throws IllegalArgumentException if format is not supported
     */
    public static Transformer getTransformer(String format) {
        String key = format.toLowerCase();
        Transformer transformer = TRANSFORMERS.get(key);
        if (transformer == null) {
            throw new IllegalArgumentException("Unknown transformer format: " + format);
        }
        return transformer;
    }

    /**
     * Register a custom transformer.
     *
     * @param format the format name
     * @param transformer the transformer instance
     */
    public static void registerTransformer(String format, Transformer transformer) {
        TRANSFORMERS.put(format.toLowerCase(), transformer);
    }

    /**
     * Get all available transformer formats.
     *
     * @return set of available formats
     */
    public static java.util.Set<String> getAvailableFormats() {
        return TRANSFORMERS.keySet();
    }
}
