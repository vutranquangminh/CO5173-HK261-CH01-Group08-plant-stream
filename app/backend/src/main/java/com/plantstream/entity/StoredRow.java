package com.plantstream.entity;
import java.util.*;
/** Internal Cassandra row projection; never returned directly by controllers. */
public record StoredRow(Map<String, Object> columns) {
    public StoredRow { columns = Collections.unmodifiableMap(new LinkedHashMap<>(columns)); }
    public Object get(String name) { return columns.get(name); }
}
