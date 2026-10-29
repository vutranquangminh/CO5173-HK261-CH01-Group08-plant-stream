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
public class SupplyServiceImpl implements SupplyService {
    private final DashboardReads reads;
    public SupplyServiceImpl(DashboardReads reads) { this.reads=reads; }
    public Inventories inventory(Solution solution, List<String> materials) { return reads.inventory(solution,materials); }
    public Page<Alert> alerts(String target, ReadQuery query) { return reads.series(QueryTable.ALERT,target,query,Alert.class); }
    public Forecasts forecast(Solution solution, String material, LocalDate from, LocalDate to) { return reads.forecast(solution,material,from,to); }
}
