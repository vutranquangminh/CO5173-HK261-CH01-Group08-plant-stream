package com.plantstream.common;
import java.time.Instant;
public record ApiResponse<T>(String code, String message, T data, Meta meta, Instant timestamp) {
    public record Meta(String solution, String source, String plantTimezone) {}
    public static <T> ApiResponse<T> success(T data, Solution solution, String source) {
        return new ApiResponse<>("SUCCESS", "OK", data,
                new Meta(solution.name(), source, "Asia/Ho_Chi_Minh"), Instant.now());
    }
}
