package com.plantstream.repository;
import com.plantstream.common.Solution;
import com.plantstream.dto.ReadQuery;
import com.plantstream.entity.StoredRow;
import java.time.*;
import java.util.*;
public interface DashboardRepository {
    String source();
    List<StoredRow> series(QueryTable table, String id, ReadQuery query);
    List<StoredRow> repairPlan(Solution solution, LocalDate day, Instant planTs);
    Optional<StoredRow> point(QueryTable table, Solution solution, String id);
    List<StoredRow> forecast(Solution solution, String material, LocalDate from, LocalDate to);
}
