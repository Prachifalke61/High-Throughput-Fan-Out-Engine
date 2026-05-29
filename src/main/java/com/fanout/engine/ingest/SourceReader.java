package com.fanout.engine.ingest;

import com.fanout.engine.model.Record;

import java.io.Closeable;
import java.util.Iterator;

/**
 * Interface for reading records from source files.
 */
public interface SourceReader extends Closeable, Iterator<Record> {
    /**
     * Get the number of records processed.
     *
     * @return total records read so far
     */
    long getRecordsRead();

    /**
     * Get the reader type.
     *
     * @return reader type name
     */
    String getReaderType();
}
