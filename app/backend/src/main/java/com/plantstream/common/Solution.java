package com.plantstream.common;
import com.plantstream.exception.BadRequestException;
public enum Solution {
    A("plant"), B("plant_b");
    private final String keyspace;
    Solution(String keyspace) { this.keyspace = keyspace; }
    public String keyspace() { return keyspace; }
    public static Solution parse(String value) {
        try { return valueOf(value); }
        catch (IllegalArgumentException | NullPointerException ex) {
            throw new BadRequestException("solution", "Must be A or B");
        }
    }
}
