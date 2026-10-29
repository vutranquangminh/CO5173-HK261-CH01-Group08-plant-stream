package com.plantstream.controller;
import com.plantstream.common.*;
import com.plantstream.repository.DashboardRepository;
import org.springframework.http.ResponseEntity;
public abstract class BaseController {
    private final DashboardRepository repository;
    protected BaseController(DashboardRepository repository) { this.repository=repository; }
    protected <T> ResponseEntity<ApiResponse<T>> ok(T data,Solution solution) {
        return ResponseEntity.ok(ApiResponse.success(data,solution,repository.source()));
    }
}
