package com.fanout.engine.transform.impl;

import com.fanout.engine.model.Record;
import com.fanout.engine.transform.Transformer;
import com.fanout.engine.transform.TransformationException;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Transforms records to XML format for legacy Message Queue sinks.
 * Source (JSON/CSV) → Sink (XML)
 */
public class XmlTransformer implements Transformer {

    @Override
    public byte[] transform(Record record) throws TransformationException {
        try {
            StringBuilder xml = new StringBuilder();
            xml.append("<record>");
            xml.append("<id>").append(escapeXml(record.getId())).append("</id>");

            // IMPORTANT: test expects direct tags like <name>John Doe</name>
            for (Map.Entry<String, Object> entry : record.getData().entrySet()) {
                String tag = sanitizeTag(entry.getKey());
                String value = entry.getValue() == null ? "" : String.valueOf(entry.getValue());

                xml.append("<").append(tag).append(">")
                        .append(escapeXml(value))
                        .append("</").append(tag).append(">");
            }

            xml.append("</record>");
            return xml.toString().getBytes(StandardCharsets.UTF_8);

        } catch (Exception e) {
            throw new TransformationException("Failed to transform record to XML: " + record.getId(), e);
        }
    }

    // Ensures tag is valid XML element name
    private String sanitizeTag(String key) {
        if (key == null || key.isBlank()) return "field";
        String cleaned = key.trim().replaceAll("[^A-Za-z0-9_\\-]", "_");
        if (!Character.isLetter(cleaned.charAt(0)) && cleaned.charAt(0) != '_') {
            cleaned = "_" + cleaned;
        }
        return cleaned;
    }

    private String escapeXml(String input) {
        if (input == null) return "";
        return input
                .replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;")
                .replace("'", "&apos;");
    }

    @Override
    public String getContentType() {
        return "application/xml";
    }

    @Override
    public String getName() {
        return "XML";
    }
}
