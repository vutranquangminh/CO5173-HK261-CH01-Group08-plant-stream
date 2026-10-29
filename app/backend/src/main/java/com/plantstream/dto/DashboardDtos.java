package com.plantstream.dto;
import java.time.*;
import java.util.*;
public final class DashboardDtos {
    private DashboardDtos() {}
    public record Oee(String line, LocalDate day, Instant minuteTs, Double availability, Double performance, Double quality, Double oee, Instant lastEventTs, Instant writeTs) {}
    public record Alert(String target, LocalDate day, Instant ts, String kind, String br, String severity, String message, Double value, Double threshold, Instant writeTs) {}
    public record Health(String machineId, String line, LocalDate day, Instant ts, Double health, Double zVibration, Double zTemp, Double zCurrent, Double zMax, Instant lastEventTs, Instant writeTs) {}
    public record Repair(Integer rank, String machineId, String line, Double risk, Double healthNow, Double healthSlope24h, Double daysSinceMaint, Instant nextStopTs, String reason, Instant writeTs) {}
    public record DefectRate(String line, LocalDate day, Instant minuteTs, Long total, Long defects, Double defectRate, Map<String, Integer> defectsByType, Instant lastEventTs, Instant writeTs) {}
    public record Bottle(String line, LocalDate day, Instant ts, String bottleId, String batchId, String result, Double score, Instant writeTs) {}
    public record BatchTrace(String batchId, String line, String product, Instant startTs, Instant endTs, Map<String, String> lots, Long bottlesTotal, Long defects, Double defectRate, Double vibrationAvg, Double tempAvg, Double pressureAvg, Double currentAvg, String worstMachine, Instant writeTs) {}
    public record Inventory(String material, Double qtyOnHand, Double consumedLastMin, Double demandNext8h, Double hoursLeft, Double reorderPoint, Integer leadTimeDays, Instant lastEventTs, Instant writeTs) {}
    public record Forecast(String material, LocalDate forecastDate, Double forecastQty, Double ma7Daily, Double qtyOnHand, LocalDate reorderDate, Integer leadTimeDays, Instant generatedTs, Instant writeTs) {}

    public record Page<T>(List<T> items, boolean hasMore) {}
    public record RepairPlan(LocalDate day, Instant planTs, List<Repair> items, boolean hasMore) {}
    public record Inventories(List<Inventory> items, List<String> missingMaterials) {}
    public record Forecasts(List<Forecast> items, List<LocalDate> missingDates) {}
}
