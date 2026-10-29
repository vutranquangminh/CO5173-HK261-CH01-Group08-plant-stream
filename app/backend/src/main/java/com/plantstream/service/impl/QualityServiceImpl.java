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
public class QualityServiceImpl implements QualityService {
    private final DashboardReads reads;
    public QualityServiceImpl(DashboardReads reads) { this.reads=reads; }
    public Page<DefectRate> defects(String line, ReadQuery query) { return reads.series(QueryTable.DEFECT,line,query,DefectRate.class); }
    public Page<Bottle> bottles(String line, ReadQuery query) { return reads.series(QueryTable.BOTTLE,line,query,Bottle.class); }
    public Page<Alert> alerts(String target, ReadQuery query) { return reads.series(QueryTable.ALERT,target,query,Alert.class); }
    public BatchTrace trace(Solution solution, String batchId) { return reads.trace(solution,batchId); }
}
