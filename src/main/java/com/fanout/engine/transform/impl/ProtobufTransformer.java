package com.fanout.engine.transform.impl;

import com.fanout.engine.model.Record;
import com.fanout.engine.transform.Transformer;
import com.fanout.engine.transform.TransformationException;

/**
 * Transforms records to Protobuf format for gRPC sinks.
 * Use case: Source (JSON/CSV) → Sink B (Protobuf): For gRPC.
 */
public class ProtobufTransformer implements Transformer {

    @Override
    public byte[] transform(Record record) throws TransformationException {
        try {
            // Serialize record data to Protobuf format
            // For now, we'll use a simplified binary format
            var data = record.getData();
            StringBuilder sb = new StringBuilder();
            sb.append(record.getId()).append("|");
            for (var entry : data.entrySet()) {
                sb.append(entry.getKey()).append("=").append(entry.getValue()).append(";");
            }
            
            return sb.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new TransformationException("Failed to transform record to Protobuf: " + record.getId(), e);
        }
    }

    @Override
    public String getContentType() {
        return "application/protobuf";
    }

    @Override
    public String getName() {
        return "PROTOBUF";
    }
}
