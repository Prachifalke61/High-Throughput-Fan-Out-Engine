package com.fanout.engine.ingest.impl;

import com.fanout.engine.ingest.SourceReader;
import com.fanout.engine.model.Record;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileReader;
import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * CSV file reader for streaming ingestion.
 * Memory-efficient: reads one record at a time without loading entire file.
 */
public class CsvSourceReader implements SourceReader {
    private static final Logger logger = LoggerFactory.getLogger(CsvSourceReader.class);
    private final CSVParser csvParser;
    private final Iterator<CSVRecord> csvIterator;
    private final AtomicLong recordsRead = new AtomicLong(0);
    private Record nextRecord;
    private boolean hasNext;

    public CsvSourceReader(Path filePath) throws IOException {
        this(filePath, CSVFormat.DEFAULT.withFirstRecordAsHeader());
    }

    public CsvSourceReader(Path filePath, CSVFormat format) throws IOException {
        try {
            this.csvParser = format.parse(new FileReader(filePath.toFile()));
            this.csvIterator = csvParser.iterator();
            this.hasNext = true;
            this.nextRecord = readNextRecord();
        } catch (IOException e) {
            logger.error("Failed to open CSV file: {}", filePath, e);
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
            if (csvIterator.hasNext()) {
                CSVRecord csvRecord = csvIterator.next();
                Map<String, Object> data = new HashMap<>(csvRecord.toMap());
                String id = generateId();
                recordsRead.incrementAndGet();
                return new Record(id, data);
            }
        } catch (Exception e) {
            logger.error("Error reading CSV record", e);
        }
        return null;
    }

    private String generateId() {
        return "csv-" + recordsRead.get();
    }

    @Override
    public long getRecordsRead() {
        return recordsRead.get();
    }

    @Override
    public String getReaderType() {
        return "CSV";
    }

    @Override
    public void close() {
        try {
            if (csvParser != null) {
                csvParser.close();
            }
        } catch (IOException e) {
            logger.error("Error closing CSV reader", e);
        }
    }
}
