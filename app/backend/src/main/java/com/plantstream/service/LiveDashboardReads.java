package com.plantstream.service;

import com.plantstream.common.QueryValidator;
import com.plantstream.dto.DashboardDtos.*;
import com.plantstream.exception.ResourceNotFoundException;
import com.plantstream.repository.QueryTable;
import java.time.*;
import java.util.*;
import org.springframework.stereotype.Service;

/** Same DTOs, partition bounds and limits as the REST dashboard, across BR1 through BR8. */
@Service
public class LiveDashboardReads {
    public record Update(Map<String,Object> snapshot, Map<String,Object> alerts) {}
    private static final List<String> LINES = List.of("L1","L2","L3");
    private static final List<String> TYPES = List.of("MIXER","FILLER","CAPPER","LABELER");
    private final DashboardReads reads;
    private final QueryValidator validator;
    public LiveDashboardReads(DashboardReads reads, QueryValidator validator) { this.reads=reads; this.validator=validator; }
    /** Store bounded latest-point summaries rather than copying a full day's trend on every change. */
    public static Update historyView(Update update) {
        var summary=new LinkedHashMap<>(update.snapshot());
        for(String key:List.of("oee","defects")) summary.put(key,((List<?>)summary.get(key)).stream().limit(1).toList());
        @SuppressWarnings("unchecked") var health=(List<Health>)summary.get("health");
        summary.put("health",health.stream().sorted(Comparator.comparing(Health::ts).reversed()).limit(1).toList());
        var plan=(RepairPlan)summary.get("repair");
        summary.put("repair",new RepairPlan(plan.day(),plan.planTs(),plan.items().stream().limit(20).toList(),plan.hasMore() || plan.items().size()>20));
        return new Update(summary,update.alerts());
    }
    public Update load(LiveSelection s) {
        Map<String,Object> data = new LinkedHashMap<>();
        for (String field: List.of("oee","overview","health","machines","defects","bottles","inventory","forecast","missing"))
            data.put(field, List.of());
        data.put("trace", null);
        data.put("repair", new RepairPlan(s.day(), null, List.of(), false));
        boolean truncated = false;
        var q = validator.series(s.solution().name(), s.day(), null, null, 60);
        switch (s.section()) {
            case "production" -> {
                var trend=reads.series(QueryTable.OEE,s.line(),q,Oee.class);
                data.put("oee",trend.items()); truncated=trend.hasMore();
                List<Oee> overview=new ArrayList<>();
                for (String line: LINES) overview.addAll(reads.series(QueryTable.OEE,line,
                        validator.series(s.solution().name(),s.day(),null,null,1),Oee.class).items());
                data.put("overview",overview);
            }
            case "maintenance" -> {
                List<Health> trend=new ArrayList<>(), machines=new ArrayList<>();
                for (int hour: List.of(0,6,12,18)) {
                    var start=s.day().atTime(hour,0).atZone(QueryValidator.PLANT_ZONE);
                    var page=reads.series(QueryTable.HEALTH,s.machine(),validator.series(s.solution().name(),s.day(),
                            start.toOffsetDateTime(),start.plusHours(6).toOffsetDateTime(),500),Health.class);
                    trend.addAll(page.items()); truncated |= page.hasMore();
                }
                for (String line:LINES) for (String type:TYPES) machines.addAll(reads.series(QueryTable.HEALTH,line+"-"+type,
                        validator.series(s.solution().name(),s.day(),null,null,1),Health.class).items());
                var plan=reads.repairPlan(s.solution(),s.day(),null);
                data.put("health",trend); data.put("machines",machines); data.put("repair",plan);
                truncated |= plan.hasMore();
            }
            case "quality" -> {
                var defects=reads.series(QueryTable.DEFECT,s.line(),q,DefectRate.class);
                var bottles=reads.series(QueryTable.BOTTLE,s.line(),validator.series(s.solution().name(),s.day(),null,null,20),Bottle.class);
                data.put("defects",defects.items()); data.put("bottles",bottles.items());
                try { data.put("trace",reads.trace(s.solution(),s.batch())); } catch (ResourceNotFoundException ignored) { }
                truncated=defects.hasMore() || bottles.hasMore();
            }
            case "supply" -> {
                var inventory=reads.inventory(s.solution(),List.of("CAP","BOTTLE","LABEL"));
                var forecast=reads.forecast(s.solution(),s.material(),s.day().plusDays(1),s.day().plusDays(3));
                data.put("inventory",inventory.items()); data.put("forecast",forecast.items());
                List<String> missing=new ArrayList<>(inventory.missingMaterials());
                forecast.missingDates().forEach(d->missing.add(d.toString())); data.put("missing",missing);
            }
            default -> throw new IllegalArgumentException("Unknown section");
        }
        data.put("truncated",truncated);
        List<String> targets=s.section().equals("production") ? java.util.stream.Stream.concat(
                TYPES.stream().map(t->s.line()+"-"+t),java.util.stream.Stream.of(s.line())).toList()
                : List.of(s.section().equals("supply") ? s.material() : s.section().equals("quality") ? s.line() : s.machine());
        List<Alert> alerts=new ArrayList<>(); boolean more=false;
        for (String target:targets) {
            var page=reads.series(QueryTable.ALERT,target,validator.series(s.solution().name(),s.day(),null,null,20),Alert.class);
            alerts.addAll(page.items()); more |= page.hasMore();
        }
        alerts.sort(Comparator.comparing(Alert::ts).reversed().thenComparing(Alert::kind));
        return new Update(data,Map.of("items",alerts,"hasMore",more));
    }
}
