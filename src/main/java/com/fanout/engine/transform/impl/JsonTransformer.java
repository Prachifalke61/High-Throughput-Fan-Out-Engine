package com.fanout.engine.transform.impl;

import com.fanout.engine.model.Record;
import com.fanout.engine.transform.Transformer;
import com.fanout.engine.transform.TransformationException;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

/**
 * Transforms records to JSON format for REST API sinks.
 * Use case: Source (JSON/CSV) → Sink A (JSON): For REST APIs.
 */
public class JsonTransformer implements Transformer {
    private static final Gson GSON = new GsonBuilder()
            .serializeNulls()
            .create();

    @Override
    public byte[] transform(Record record) throws TransformationException {
        try {
            // Add metadata to the record
            var enriched = record.getData();
            enriched.put("_id", record.getId());
            enriched.put("_timestamp", record.getTimestamp());
            enriched.put("_retryCount", record.getRetryCount());

            String json = GSON.toJson(enriched);
            return json.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new TransformationException("Failed to transform record to JSON: " + record.getId(), e);
        }
    }

    @Override
    public String getContentType() {
        return "application/json";
    }

    @Override
    public String getName() {
        return "JSON";
    }
}
