package com.plantstream.mapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.plantstream.entity.StoredRow;
import java.util.*;
import org.springframework.stereotype.Component;

@Component
public class DashboardMapper {
    private final ObjectMapper json;
    public DashboardMapper(ObjectMapper json) { this.json = json; }
    public <T> T toDto(StoredRow row, Class<T> type) {
        Map<String, Object> values = new LinkedHashMap<>();
        row.columns().forEach((key, value) -> values.put(camel(key), value));
        Map<String, Object> projected = new LinkedHashMap<>();
        for (var component : type.getRecordComponents()) projected.put(component.getName(), values.get(component.getName()));
        return json.convertValue(projected, type);
    }
    private String camel(String name) {
        StringBuilder result = new StringBuilder();
        boolean upper = false;
        for (char c : name.toCharArray()) {
            if (c == '_') upper = true;
            else { result.append(upper ? Character.toUpperCase(c) : c); upper = false; }
        }
        return result.toString();
    }
}
