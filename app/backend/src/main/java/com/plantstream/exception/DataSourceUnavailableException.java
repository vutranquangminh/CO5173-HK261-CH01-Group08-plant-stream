package com.plantstream.exception;
public class DataSourceUnavailableException extends RuntimeException {
    public DataSourceUnavailableException(Throwable cause) { super("Data source unavailable", cause); }
}
