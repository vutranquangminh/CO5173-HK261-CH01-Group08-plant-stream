package com.plantstream.repository;
import com.datastax.oss.driver.api.core.DriverException;
import com.datastax.oss.driver.api.core.cql.*;
import com.plantstream.common.Solution;
import com.plantstream.dto.ReadQuery;
import com.plantstream.entity.StoredRow;
import com.plantstream.exception.DataSourceUnavailableException;
import java.time.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Repository;

@Repository
@ConditionalOnProperty(name="app.data-source",havingValue="cassandra",matchIfMissing=true)
public class CassandraDashboardRepository implements DashboardRepository {
    private final CassandraSessionProvider sessions;
    private final Map<String, PreparedStatement> prepared = new ConcurrentHashMap<>();
    public CassandraDashboardRepository(CassandraSessionProvider sessions) { this.sessions=sessions; }
    public String source() { return "cassandra"; }
    private String select(QueryTable table, Solution solution) { return "SELECT "+table.columns+" FROM "+solution.keyspace()+"."+table.table; }
    private List<StoredRow> read(String cql, Object... values) {
        try {
            PreparedStatement statement = prepared.computeIfAbsent(cql, q -> sessions.get().prepare(q));
            List<StoredRow> rows = new ArrayList<>();
            for (Row row : sessions.get().execute(statement.bind(values))) {
                Map<String,Object> columns = new LinkedHashMap<>();
                row.getColumnDefinitions().forEach(column -> columns.put(column.getName().asInternal(),row.getObject(column.getName())));
                rows.add(new StoredRow(columns));
            }
            return rows;
        } catch (DriverException | IllegalStateException ex) { throw new DataSourceUnavailableException(ex); }
    }
    public List<StoredRow> series(QueryTable table, String id, ReadQuery q) {
        if (!Set.of(QueryTable.OEE,QueryTable.ALERT,QueryTable.HEALTH,QueryTable.DEFECT,QueryTable.BOTTLE).contains(table))
            throw new IllegalArgumentException("Not a time series table");
        String cql=select(table,q.solution())+" WHERE "+table.entityKey+"=? AND day=?";
        if (q.from()!=null) return read(cql+" AND "+table.timeKey+">=? AND "+table.timeKey+"<? LIMIT ?",id,q.day(),q.from(),q.to(),q.limit()+1);
        return read(cql+" LIMIT ?",id,q.day(),q.limit()+1);
    }
    public List<StoredRow> repairPlan(Solution solution, LocalDate day, Instant planTs) {
        String cql=select(QueryTable.REPAIR,solution)+" WHERE day=?";
        if (planTs==null) {
            var latest=read("SELECT plan_ts FROM "+solution.keyspace()+".repair_plan WHERE day=? LIMIT 1",day);
            if (latest.isEmpty()) return List.of();
            planTs=(Instant)latest.getFirst().get("plan_ts");
        }
        return read(cql+" AND plan_ts=? LIMIT 501",day,planTs);
    }
    public Optional<StoredRow> point(QueryTable table, Solution solution, String id) {
        if (table!=QueryTable.TRACE && table!=QueryTable.INVENTORY) throw new IllegalArgumentException("Not a point table");
        return read(select(table,solution)+" WHERE "+table.entityKey+"=?",id).stream().findFirst();
    }
    public List<StoredRow> forecast(Solution solution, String material, LocalDate from, LocalDate to) {
        return read(select(QueryTable.FORECAST,solution)+" WHERE material=? AND forecast_date>=? AND forecast_date<=?",material,from,to);
    }
}
