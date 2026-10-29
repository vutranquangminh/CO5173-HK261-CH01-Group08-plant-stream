package com.plantstream;

import com.datastax.oss.driver.api.core.CqlSession;
import com.plantstream.repository.CassandraSessionProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.CassandraContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
class CassandraApiIT {
    @Container
    static final CassandraContainer<?> CASSANDRA = new CassandraContainer<>("cassandra:4.1")
            .withEnv("MAX_HEAP_SIZE", "512M").withEnv("HEAP_NEWSIZE", "128M")
            .withStartupTimeout(Duration.ofMinutes(4));

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        registry.add("app.cassandra.host", CASSANDRA::getHost);
        registry.add("app.cassandra.port", () -> CASSANDRA.getMappedPort(9042));
        registry.add("app.cassandra.local-datacenter", () -> "datacenter1");
        registry.add("app.data-source", () -> "cassandra");
    }

    @Autowired private MockMvc mvc;

    private static CqlSession session(String keyspace) {
        var builder = CqlSession.builder()
                .addContactPoint(new InetSocketAddress(CASSANDRA.getHost(), CASSANDRA.getMappedPort(9042)))
                .withLocalDatacenter("datacenter1");
        if (keyspace != null) builder.withKeyspace(keyspace);
        return builder.build();
    }

    private static String resource(String name) throws IOException {
        try (var input = Objects.requireNonNull(CassandraApiIT.class.getResourceAsStream("/schema/"+name))) {
            return new String(input.readAllBytes(), StandardCharsets.UTF_8).replaceAll("(?m)--.*$", "");
        }
    }

    private static void executeScript(CqlSession session, String script) {
        for (String statement : script.split(";")) if (!statement.isBlank()) session.execute(statement);
    }

    @BeforeAll
    static void seedRealRepositorySchema() throws Exception {
        try (var connection = session(null)) { executeScript(connection, resource("keyspaces.cql")); }
        for (String keyspace : new String[]{"plant", "plant_b"}) {
            try (var connection = session(keyspace)) {
                executeScript(connection, resource("tables.cql"));
                double oee = keyspace.equals("plant") ? 0.85 : 0.42;
                connection.execute("INSERT INTO oee_by_line (line,day,minute_ts,oee,quality) VALUES ('L1','2026-10-29','2026-10-29T03:00:00Z',"+oee+",0.99)");
                connection.execute("INSERT INTO machine_health (machine_id,day,ts,line,health) VALUES ('L1-CAPPER','2026-10-29','2026-10-29T03:00:00Z','L1',72)");
                connection.execute("INSERT INTO defect_rate (line,day,minute_ts,total,defects,defect_rate,defects_by_type) VALUES ('L1','2026-10-29','2026-10-29T03:00:00Z',100,2,0.02,{'MISSING_CAP':2})");
                connection.execute("INSERT INTO defective_bottles (line,day,ts,bottle_id,batch_id,result) VALUES ('L1','2026-10-29','2026-10-29T03:00:00Z','B1','BATCH-001','MISSING_CAP')");
                connection.execute("INSERT INTO batch_trace (batch_id,line,lots,bottles_total) VALUES ('BATCH-001','L1',{'CAP':'LOT-001'},100)");
                connection.execute("INSERT INTO inventory_now (material,qty_on_hand,demand_next_8h) VALUES ('CAP',10000,12000)");
                connection.execute("INSERT INTO material_forecast (material,forecast_date,forecast_qty,ma7_daily) VALUES ('CAP','2026-10-30',1100,1100)");
                connection.execute("INSERT INTO repair_plan (day,plan_ts,rank,machine_id,health_slope_24h) VALUES ('2026-10-29','2026-10-29T02:00:00Z',1,'L1-MIXER',-1)");
                connection.execute("INSERT INTO repair_plan (day,plan_ts,rank,machine_id,health_slope_24h) VALUES ('2026-10-29','2026-10-29T03:00:00Z',2,'L1-CAPPER',-0.5)");
                for (String kind : new String[]{"MACHINE_STOP", "MATERIAL_SHORTAGE"}) {
                    connection.execute("INSERT INTO alerts (target,day,ts,kind,br,severity) VALUES ('CAP','2026-10-29','2026-10-29T03:00:00Z','"+kind+"','BR7','WARN')");
                }
            }
        }
    }

    @Test
    void readsDifferentAAndBRows() throws Exception {
        for (String solution : new String[]{"A","B"}) {
            mvc.perform(get("/api/v1/production/lines/L1/oee?day=2026-10-29&solution="+solution))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.meta.source").value("cassandra"))
                    .andExpect(jsonPath("$.meta.solution").value(solution))
                    .andExpect(jsonPath("$.data.items[0].oee").value(solution.equals("A")?0.85:0.42));
        }
    }

    @Test
    void readsRemainingBusinessRequirementsFromRealCql() throws Exception {
        String[] routes = {
                "/production/alerts?target=CAP&day=2026-10-29",
                "/maintenance/machines/L1-CAPPER/health?day=2026-10-29",
                "/maintenance/repair-plans?day=2026-10-29",
                "/quality/defect-rates?line=L1&day=2026-10-29",
                "/quality/defective-bottles?line=L1&day=2026-10-29",
                "/quality/alerts?target=CAP&day=2026-10-29",
                "/supply/inventory?materials=CAP",
                "/supply/alerts?target=CAP&day=2026-10-29",
                "/supply/forecast?material=CAP&fromDate=2026-10-30&toDate=2026-11-01"
        };
        for (String route : routes) {
            mvc.perform(get("/api/v1"+route)).andExpect(status().isOk())
                    .andExpect(jsonPath("$.data.items[0]").exists());
        }
        mvc.perform(get("/api/v1/quality/batches/BATCH-001/trace"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.data.lots.CAP").value("LOT-001"));
        mvc.perform(get("/api/v1/quality/defect-rates?line=L1&day=2026-10-29"))
                .andExpect(jsonPath("$.data.items[0].defectsByType.MISSING_CAP").value(2));
    }

    @Test
    void latestRepairPlanNeverMixesVersionsAndNumericSuffixesMap() throws Exception {
        mvc.perform(get("/api/v1/maintenance/repair-plans?day=2026-10-29"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.planTs").value("2026-10-29T03:00:00Z"))
                .andExpect(jsonPath("$.data.items.length()").value(1))
                .andExpect(jsonPath("$.data.items[0].rank").value(2))
                .andExpect(jsonPath("$.data.items[0].healthSlope24h").value(-0.5));
    }

    @Test
    void explicitPlanVersionReturnsOnlyThatVersion() throws Exception {
        mvc.perform(get("/api/v1/maintenance/repair-plans?day=2026-10-29&planTs=2026-10-29T02:00:00Z"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.items[0].machineId").value("L1-MIXER"));
    }

    @Test
    void sameTimestampAlertsKeepKindsAndReportTruncation() throws Exception {
        mvc.perform(get("/api/v1/supply/alerts?target=CAP&day=2026-10-29&limit=1"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.data.items.length()").value(1))
                .andExpect(jsonPath("$.data.hasMore").value(true));
        mvc.perform(get("/api/v1/supply/alerts?target=CAP&day=2026-10-29"))
                .andExpect(jsonPath("$.data.items.length()").value(2))
                .andExpect(jsonPath("$.data.items[0].kind").value("MACHINE_STOP"))
                .andExpect(jsonPath("$.data.items[1].kind").value("MATERIAL_SHORTAGE"));
    }

    @Test
    void rangeBoundariesAndNullsArePreserved() throws Exception {
        mvc.perform(get("/api/v1/production/lines/L1/oee?day=2026-10-29&from=2026-10-28T17:00:00Z&to=2026-10-29T03:00:00Z"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.data.items").isEmpty());
        mvc.perform(get("/api/v1/production/lines/L1/oee?day=2026-10-29"))
                .andExpect(jsonPath("$.data.items[0].availability").doesNotExist());
    }

    @Test
    void missingRecordsAreExplicitAndInventoryOrderIsPreserved() throws Exception {
        mvc.perform(get("/api/v1/supply/inventory?materials=UNKNOWN&materials=CAP"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.data.missingMaterials[0]").value("UNKNOWN"))
                .andExpect(jsonPath("$.data.items[0].material").value("CAP"))
                .andExpect(jsonPath("$.data.items[0].demandNext8h").value(12000.0));
        mvc.perform(get("/api/v1/supply/forecast?material=CAP&fromDate=2026-10-30&toDate=2026-11-01"))
                .andExpect(jsonPath("$.data.missingDates.length()").value(2));
        mvc.perform(get("/api/v1/quality/batches/UNKNOWN/trace"))
                .andExpect(status().isNotFound());
    }
}
