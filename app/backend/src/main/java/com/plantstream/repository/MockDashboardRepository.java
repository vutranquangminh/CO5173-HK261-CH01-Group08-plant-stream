package com.plantstream.repository;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.plantstream.common.Solution;
import com.plantstream.dto.ReadQuery;
import com.plantstream.entity.StoredRow;
import java.io.IOException;
import java.time.*;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Repository;

@Repository
@ConditionalOnProperty(name="app.data-source",havingValue="mock")
public class MockDashboardRepository implements DashboardRepository {
    private final Map<String,List<StoredRow>> tables=new LinkedHashMap<>();
    public MockDashboardRepository(ObjectMapper mapper) throws IOException {
        try(var input=new ClassPathResource("mock-data.json").getInputStream()) {
            Map<String,List<Map<String,Object>>> fixture=mapper.readValue(input,new TypeReference<>() {});
            fixture.forEach((table,rows)->tables.put(table,rows.stream().map(row->{
                Map<String,Object> values=new LinkedHashMap<>(row);
                values.replaceAll((key,value)->{
                    if(value==null) return null;
                    if(key.equals("day")||key.equals("forecast_date")||key.equals("reorder_date")) return LocalDate.parse(value.toString());
                    if(key.equals("ts")||key.endsWith("_ts")) return Instant.parse(value.toString());
                    return value;
                });
                return new StoredRow(values);
            }).toList()));
        }
    }
    public String source() { return "mock"; }
    private List<StoredRow> rows(QueryTable table,Solution solution) {
        // B intentionally has no fixture: it demonstrates source isolation, not fabricated batch results.
        return solution==Solution.B?List.of():tables.getOrDefault(table.table,List.of());
    }
    public List<StoredRow> series(QueryTable table,String id,ReadQuery q) {
        return rows(table,q.solution()).stream().filter(r->Objects.equals(r.get(table.entityKey),id)&&Objects.equals(r.get("day"),q.day()))
            .filter(r->q.from()==null||(!((Instant)r.get(table.timeKey)).isBefore(q.from())&&((Instant)r.get(table.timeKey)).isBefore(q.to())))
            .sorted(Comparator.comparing((StoredRow r)->(Instant)r.get(table.timeKey)).reversed())
            .limit(q.limit()+1L).toList();
    }
    public List<StoredRow> repairPlan(Solution solution,LocalDate day,Instant planTs) {
        return rows(QueryTable.REPAIR,solution).stream().filter(r->Objects.equals(r.get("day"),day))
            .filter(r->planTs==null||Objects.equals(r.get("plan_ts"),planTs)).toList();
    }
    public Optional<StoredRow> point(QueryTable table,Solution solution,String id) {
        return rows(table,solution).stream().filter(r->Objects.equals(r.get(table.entityKey),id)).findFirst();
    }
    public List<StoredRow> forecast(Solution solution,String material,LocalDate from,LocalDate to) {
        return rows(QueryTable.FORECAST,solution).stream().filter(r->Objects.equals(r.get("material"),material))
            .filter(r->!((LocalDate)r.get("forecast_date")).isBefore(from)&&!((LocalDate)r.get("forecast_date")).isAfter(to)).toList();
    }
}
