package com.example.scheduler.shared.jdbc;

import java.util.Map;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/** Flat string maps stored as jsonb (trace propagation headers). */
public final class JsonMaps {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final TypeReference<Map<String, String>> TYPE = new TypeReference<>() { };

    private JsonMaps() {
    }

    /** Null for an empty map, so "no context" is stored as SQL NULL. */
    public static String toJson(Map<String, String> map) {
        return map == null || map.isEmpty() ? null : MAPPER.writeValueAsString(map);
    }

    public static Map<String, String> fromJson(String json) {
        return json == null ? Map.of() : Map.copyOf(MAPPER.readValue(json, TYPE));
    }
}
