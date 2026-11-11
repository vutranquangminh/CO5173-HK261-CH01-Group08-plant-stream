package com.plantstream.service;
import com.plantstream.dto.DashboardDtos.*;
import com.plantstream.dto.ReadQuery;
import com.plantstream.common.Solution;
import java.time.*;
import java.util.*;
public interface MaintenanceService {
    Page<Health> health(String machineId, ReadQuery query);
    RepairPlan repairPlan(Solution solution, LocalDate day, Instant planTs);
}
