package com.plantstream.exception;
public class BadRequestException extends RuntimeException {
    private final String field;
    public BadRequestException(String field, String message) { super(message); this.field = field; }
    public String field() { return field; }
}
