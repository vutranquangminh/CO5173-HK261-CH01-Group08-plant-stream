package com.plantstream.dto;
import com.plantstream.common.Solution;
import java.time.Instant;
import java.time.LocalDate;
public record ReadQuery(Solution solution, LocalDate day, Instant from, Instant to, int limit) {}
