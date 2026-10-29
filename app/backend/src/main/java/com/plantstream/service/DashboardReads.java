package com.plantstream.service;
import com.plantstream.dto.DashboardDtos.*;
import com.plantstream.dto.ReadQuery;
import com.plantstream.common.*;
import com.plantstream.entity.StoredRow;
import com.plantstream.exception.ResourceNotFoundException;
import com.plantstream.mapper.DashboardMapper;
import com.plantstream.repository.*;
import java.time.*;
import java.util.*;
import org.springframework.stereotype.Service;

@Service
public class DashboardReads {
    private final DashboardRepository repository;
    private final DashboardMapper mapper;
    private final QueryValidator validator;
    public DashboardReads(DashboardRepository repository, DashboardMapper mapper, QueryValidator validator) {
        this.repository=repository; this.mapper=mapper; this.validator=validator;
    }
    public <T> Page<T> series(QueryTable table, String id, ReadQuery q, Class<T> type) {
        var rows=repository.series(table,id,q);
        return new Page<>(rows.stream().limit(q.limit()).map(r->mapper.toDto(r,type)).toList(),rows.size()>q.limit());
    }
    public RepairPlan repairPlan(Solution solution, LocalDate day, Instant planTs) {
        var rows=repository.repairPlan(solution,day,planTs);
        return new RepairPlan(day,rows.isEmpty()?null:(Instant)rows.getFirst().get("plan_ts"),
            rows.stream().limit(500).map(r->mapper.toDto(r,Repair.class)).toList(),rows.size()>500);
    }
    public BatchTrace trace(Solution solution, String batchId) {
        return mapper.toDto(repository.point(QueryTable.TRACE,solution,validator.id("batchId",batchId)).orElseThrow(ResourceNotFoundException::new),BatchTrace.class);
    }
    public Inventories inventory(Solution solution, List<String> materials) {
        validator.materials(materials);
        List<Inventory> items=new ArrayList<>(); List<String> missing=new ArrayList<>();
        for (String material:materials) {
            var row=repository.point(QueryTable.INVENTORY,solution,material);
            if (row.isPresent()) items.add(mapper.toDto(row.get(),Inventory.class)); else missing.add(material);
        }
        return new Inventories(List.copyOf(items),List.copyOf(missing));
    }
    public Forecasts forecast(Solution solution,String material,LocalDate from,LocalDate to) {
        validator.id("material",material); validator.forecastDates(from,to);
        var items=repository.forecast(solution,material,from,to).stream().map(r->mapper.toDto(r,Forecast.class)).toList();
        var present=new HashSet<>(items.stream().map(Forecast::forecastDate).toList());
        return new Forecasts(items,from.datesUntil(to.plusDays(1)).filter(d->!present.contains(d)).toList());
    }
}
