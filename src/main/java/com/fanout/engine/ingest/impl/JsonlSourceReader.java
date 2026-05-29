package com.fanout.engine.ingest.impl;

import com.fanout.engine.ingest.SourceReader;
import com.fanout.engine.model.Record;
import com.google.gson.Gson;
import com.google.gson.JsonSyntaxException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * JSONL file reader for streaming ingestion.
 * Memory-efficient: reads one JSON line at a time without loading entire file.
 */
public class JsonlSourceReader implements SourceReader {
    private static final Logger logger = LoggerFactory.getLogger(JsonlSourceReader.class);
    private static final Gson GSON = new Gson();
    private final BufferedReader reader;
    private final AtomicLong recordsRead = new AtomicLong(0);
    private Record nextRecord;

    public JsonlSourceReader(Path filePath) throws IOException {
        try {
            this.reader = new BufferedReader(new FileReader(filePath.toFile()));
            this.nextRecord = readNextRecord();
        } catch (IOException e) {
            logger.error("Failed to open JSONL file: {}", filePath, e);
            throw e;
        }
    }

    @Override
    public boolean hasNext() {
        return nextRecord != null;
    }

    @Override
    public Record next() {
        if (!hasNext()) {
            throw new NoSuchElementException("No more records");
        }
        Record current = nextRecord;
        nextRecord = readNextRecord();
        return current;
    }

    private Record readNextRecord() {
        try {
            String line = reader.readLine();
            if (line != null && !line.trim().isEmpty()) {
                try {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> data = GSON.fromJson(line, Map.class);
                    if (data == null) {
                        data = new HashMap<>();
                    }
                    String id = generateId();
                    recordsRead.incrementAndGet();
                    return new Record(id, data);
                } catch (JsonSyntaxException e) {
                    logger.warn("Skipping invalid JSON line: {}", e.getMessage());
                    return readNextRecord(); // Skip invalid lines
                }
            }
        } catch (IOException e) {
            logger.error("Error reading JSONL record", e);
        }
        return null;
    }

    private String generateId() {
        return "jsonl-" + recordsRead.get();
    }

    @Override
    public long getRecordsRead() {
        return recordsRead.get();
    }

    @Override
    public String getReaderType() {
        return "JSONL";
    }

    @Override
    public void close() {
        try {
            if (reader != null) {
                reader.close();
            }
        } catch (IOException e) {
            logger.error("Error closing JSONL reader", e);
        }
    }
}
