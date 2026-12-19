package dev.ledgerflow.persistence;

import java.util.LinkedHashMap;
import java.util.Map;

/** Minimal JSON object builder for review evidence: strings (escaped), longs and nulls only. */
final class EvidenceJson {

    private final Map<String, Object> fields = new LinkedHashMap<>();

    static EvidenceJson object() {
        return new EvidenceJson();
    }

    EvidenceJson put(String name, Object value) {
        if (value != null && !(value instanceof String) && !(value instanceof Long) && !(value instanceof Integer)) {
            value = value.toString();
        }
        fields.put(name, value);
        return this;
    }

    String build() {
        StringBuilder out = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, Object> e : fields.entrySet()) {
            if (!first) {
                out.append(',');
            }
            first = false;
            quote(out, e.getKey());
            out.append(':');
            Object v = e.getValue();
            if (v == null) {
                out.append("null");
            } else if (v instanceof String s) {
                quote(out, s);
            } else {
                out.append(v);
            }
        }
        return out.append('}').toString();
    }

    private static void quote(StringBuilder out, String s) {
        out.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        out.append('"');
    }
}
