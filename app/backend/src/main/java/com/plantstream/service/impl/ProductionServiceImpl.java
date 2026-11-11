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
public class ProductionServiceImpl implements ProductionService {
    private final DashboardReads reads;
    public ProductionServiceImpl(DashboardReads reads) { this.reads=reads; }
    public Page<Oee> oee(String line, ReadQuery query) { return reads.series(QueryTable.OEE,line,query,Oee.class); }
    public Page<Alert> alerts(String target, ReadQuery query) { return reads.series(QueryTable.ALERT,target,query,Alert.class); }
}
