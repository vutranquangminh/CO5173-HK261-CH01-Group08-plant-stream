package com.plantstream.service.impl;
import com.plantstream.dto.DashboardDtos.*;
import com.plantstream.dto.ReadQuery;
import com.plantstream.common.Solution;
import java.time.*;
import java.util.*;
import com.plantstream.service.*;
import com.plantstream.repository.QueryTable;
import org.springframework.stereotype.Service;
@Service
public class MaintenanceServiceImpl implements MaintenanceService {
    private final DashboardReads reads;
    public MaintenanceServiceImpl(DashboardReads reads) { this.reads=reads; }
    public Page<Health> health(String machineId, ReadQuery query) { return reads.series(QueryTable.HEALTH,machineId,query,Health.class); }
    public RepairPlan repairPlan(Solution solution, LocalDate day, Instant planTs) { return reads.repairPlan(solution,day,planTs); }
}
