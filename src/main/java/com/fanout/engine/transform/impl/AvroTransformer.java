package com.fanout.engine.transform.impl;

import com.fanout.engine.model.Record;
import com.fanout.engine.transform.Transformer;
import com.fanout.engine.transform.TransformationException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.Encoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;

import java.io.ByteArrayOutputStream;

/**
 * Transforms records to Avro format for Wide-column DB sinks.
 * Use case: Source (JSON/CSV) → Sink D (Avro/CQL Map): For Wide-column DBs.
 */
public class AvroTransformer implements Transformer {
    private final Schema schema;

    public AvroTransformer() {
        // Define a flexible schema that can handle various data types
        this.schema = new Schema.Parser().parse("""
            {
              "type": "record",
              "name": "FanoutRecord",
              "namespace": "com.fanout",
              "fields": [
                {"name": "id", "type": "string"},
                {"name": "timestamp", "type": "long"},
                {"name": "retryCount", "type": "int"},
                {
                  "name": "data",
                  "type": {
                    "type": "map",
                    "values": "string"
                  }
                }
              ]
            }
            """);
    }

    @Override
    public byte[] transform(Record record) throws TransformationException {
        try {
            GenericRecord avroRecord = new GenericData.Record(schema);
            avroRecord.put("id", record.getId());
            avroRecord.put("timestamp", record.getTimestamp());
            avroRecord.put("retryCount", record.getRetryCount());
            
            // Convert data map to string map for Avro
            var stringMap = new java.util.HashMap<String, String>();
            for (var entry : record.getData().entrySet()) {
                stringMap.put(entry.getKey(), String.valueOf(entry.getValue()));
            }
            avroRecord.put("data", stringMap);
            
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            Encoder encoder = EncoderFactory.get().binaryEncoder(out, null);
            DatumWriter<GenericRecord> writer = new SpecificDatumWriter<>(schema);
            writer.write(avroRecord, encoder);
            encoder.flush();
            
            return out.toByteArray();
        } catch (Exception e) {
            throw new TransformationException("Failed to transform record to Avro: " + record.getId(), e);
        }
    }

    @Override
    public String getContentType() {
        return "application/x-avro";
    }

    @Override
    public String getName() {
        return "AVRO";
    }
}
