package com.plantstream.repository;

import com.fasterxml.jackson.databind.*;
import com.plantstream.service.LiveSelection;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Repository;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;

/** Cassandra snapshot audit. No extra database; fixed retention is declared in tables.cql. */
@Repository
public class DashboardHistory {
    public record Entry(Instant recordedAt, JsonNode payload) {}
    private final ObjectProvider<CassandraSessionProvider> providers;
    private final ObjectMapper json;
    private final Map<String,PreparedStatement> prepared=new ConcurrentHashMap<>();
    public DashboardHistory(ObjectProvider<CassandraSessionProvider> providers,ObjectMapper json) { this.providers=providers; this.json=json; }
    public boolean enabled() { return providers.getIfAvailable()!=null; }
    public void save(LiveSelection selection, String payload, Instant at) {
        var sessions=providers.getIfAvailable(); if (sessions==null) return;
        String cql="INSERT INTO "+selection.solution().keyspace()+".dashboard_history (section,selected_day,selection,recorded_at,payload) VALUES (?,?,?,?,?)";
        var statement=prepared.computeIfAbsent(cql,q->sessions.get().prepare(q));
        sessions.get().execute(statement.bind(selection.section(),selection.day(),selection.identity(),at,payload));
    }
    public List<Entry> read(LiveSelection selection, int limit) {
        var sessions=providers.getIfAvailable(); if (sessions==null) return List.of();
        String cql="SELECT recorded_at,payload FROM "+selection.solution().keyspace()+".dashboard_history WHERE section=? AND selected_day=? AND selection=? LIMIT ?";
        var statement=prepared.computeIfAbsent(cql,q->sessions.get().prepare(q));
        List<Entry> result=new ArrayList<>();
        for (var row:sessions.get().execute(statement.bind(selection.section(),selection.day(),selection.identity(),limit))) {
            try { result.add(new Entry(row.getInstant("recorded_at"),json.readTree(row.getString("payload")))); }
            catch (com.fasterxml.jackson.core.JsonProcessingException ex) { throw new IllegalStateException("Invalid history payload",ex); }
        }
        return result;
    }
}
