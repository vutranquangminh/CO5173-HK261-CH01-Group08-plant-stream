package com.plantstream.service;
import com.plantstream.dto.DashboardDtos.*;
import com.plantstream.dto.ReadQuery;
import com.plantstream.common.Solution;
import java.time.*;
import java.util.*;
public interface QualityService {
    Page<DefectRate> defects(String line, ReadQuery query);
    Page<Bottle> bottles(String line, ReadQuery query);
    Page<Alert> alerts(String target, ReadQuery query);
    BatchTrace trace(Solution solution, String batchId);
}
