package com.plantstream.service;
import com.plantstream.dto.DashboardDtos.*;
import com.plantstream.dto.ReadQuery;
import com.plantstream.common.Solution;
import java.time.*;
import java.util.*;
public interface SupplyService {
    Inventories inventory(Solution solution, List<String> materials);
    Page<Alert> alerts(String target, ReadQuery query);
    Forecasts forecast(Solution solution, String material, LocalDate from, LocalDate to);
}
