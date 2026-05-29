package com.fanout.engine.ingest.impl;

import com.fanout.engine.ingest.SourceReader;
import com.fanout.engine.model.Record;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Fixed-width file reader for streaming ingestion.
 * Memory-efficient: reads one line at a time without loading entire file.
 */
public class FixedWidthSourceReader implements SourceReader {
    private static final Logger logger = LoggerFactory.getLogger(FixedWidthSourceReader.class);
    private final BufferedReader reader;
    private final List<ColumnDefinition> columns;
    private final AtomicLong recordsRead = new AtomicLong(0);
    private Record nextRecord;

    public FixedWidthSourceReader(Path filePath, List<ColumnDefinition> columns) throws IOException {
        try {
            this.reader = new BufferedReader(new FileReader(filePath.toFile()));
            this.columns = new ArrayList<>(columns);
            this.nextRecord = readNextRecord();
        } catch (IOException e) {
            logger.error("Failed to open fixed-width file: {}", filePath, e);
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
            if (line != null && !line.isEmpty()) {
                Map<String, Object> data = new HashMap<>();
                for (ColumnDefinition col : columns) {
                    int start = col.startPosition;
                    int end = Math.min(col.startPosition + col.width, line.length());
                    String value = start < line.length() ? line.substring(start, end).trim() : "";
                    data.put(col.name, value);
                }
                String id = generateId();
                recordsRead.incrementAndGet();
                return new Record(id, data);
            }
        } catch (IOException e) {
            logger.error("Error reading fixed-width record", e);
        }
        return null;
    }

    private String generateId() {
        return "fixedw-" + recordsRead.get();
    }

    @Override
    public long getRecordsRead() {
        return recordsRead.get();
    }

    @Override
    public String getReaderType() {
        return "FIXED_WIDTH";
    }

    @Override
    public void close() {
        try {
            if (reader != null) {
                reader.close();
            }
        } catch (IOException e) {
            logger.error("Error closing fixed-width reader", e);
        }
    }

    /**
     * Column definition for fixed-width files.
     */
    public static class ColumnDefinition {
        public final String name;
        public final int startPosition;
        public final int width;

        public ColumnDefinition(String name, int startPosition, int width) {
            this.name = name;
            this.startPosition = startPosition;
            this.width = width;
        }
    }
}
