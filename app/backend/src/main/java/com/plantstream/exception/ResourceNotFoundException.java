package com.plantstream.exception;
public class ResourceNotFoundException extends RuntimeException {
    public ResourceNotFoundException() { super("Requested record was not found"); }
}
