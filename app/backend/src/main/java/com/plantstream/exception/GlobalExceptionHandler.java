package com.plantstream.exception;
import com.plantstream.common.ApiError;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

@RestControllerAdvice(basePackages = "com.plantstream.controller")
public class GlobalExceptionHandler {
    private static final Logger LOG = LoggerFactory.getLogger(GlobalExceptionHandler.class);
    @ExceptionHandler(org.springframework.web.server.ResponseStatusException.class)
    ResponseEntity<ApiError> status(org.springframework.web.server.ResponseStatusException ex) {
        return ResponseEntity.status(ex.getStatusCode()).body(ApiError.of("REQUEST_REJECTED", ex.getReason(), List.of()));
    }
    @ExceptionHandler(BadRequestException.class)
    ResponseEntity<ApiError> invalid(BadRequestException ex) { return invalid(ex.field(), ex.getMessage()); }
    @ExceptionHandler(MissingServletRequestParameterException.class)
    ResponseEntity<ApiError> missing(MissingServletRequestParameterException ex) { return invalid(ex.getParameterName(), "Required parameter"); }
    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    ResponseEntity<ApiError> mismatch(MethodArgumentTypeMismatchException ex) { return invalid(ex.getName(), "Invalid parameter format"); }
    private ResponseEntity<ApiError> invalid(String field, String message) {
        return ResponseEntity.badRequest().body(ApiError.of("INVALID_REQUEST", "Invalid request parameters", List.of(new ApiError.FieldError(field, message))));
    }
    @ExceptionHandler(ResourceNotFoundException.class)
    ResponseEntity<ApiError> notFound(ResourceNotFoundException ex) {
        return ResponseEntity.status(404).body(ApiError.of("NOT_FOUND", ex.getMessage(), List.of()));
    }
    @ExceptionHandler(DataSourceUnavailableException.class)
    ResponseEntity<ApiError> unavailable(DataSourceUnavailableException ex) {
        LOG.warn("Cassandra read failed", ex);
        return ResponseEntity.status(503).body(ApiError.of("DATA_SOURCE_UNAVAILABLE", "Data source is temporarily unavailable", List.of()));
    }
    @ExceptionHandler(Exception.class)
    ResponseEntity<ApiError> unexpected(Exception ex) {
        LOG.error("Unexpected API error", ex);
        return ResponseEntity.internalServerError().body(ApiError.of("INTERNAL_ERROR", "Unexpected server error", List.of()));
    }
}
