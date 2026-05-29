package com.fanout.engine.transform;

import com.fanout.engine.model.Record;

/**
 * Strategy pattern for transforming records to different formats.
 */
public interface Transformer {
    /**
     * Transform a record to the target format.
     *
     * @param record the source record
     * @return transformed data as byte array
     * @throws TransformationException if transformation fails
     */
    byte[] transform(Record record) throws TransformationException;

    /**
     * Gets the content type for this transformation.
     *
     * @return content type string
     */
    String getContentType();

    /**
     * Gets the transformer name/type.
     *
     * @return transformer name
     */
    String getName();
}
