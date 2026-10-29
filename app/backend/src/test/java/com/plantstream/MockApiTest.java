package com.plantstream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("mock")
class MockApiTest {
    @Autowired private MockMvc mvc;

    @ParameterizedTest
    @ValueSource(strings = {
        "/production/lines/L1/oee?day=2026-10-29",
        "/production/alerts?target=L1-CAPPER&day=2026-10-29",
        "/maintenance/machines/L1-CAPPER/health?day=2026-10-29",
        "/maintenance/repair-plans?day=2026-10-29",
        "/quality/defect-rates?line=L1&day=2026-10-29",
        "/quality/defective-bottles?line=L1&day=2026-10-29",
        "/quality/alerts?target=L1-CAPPER&day=2026-10-29",
        "/quality/batches/BATCH-001/trace",
        "/supply/inventory?materials=CAP",
        "/supply/alerts?target=L1-CAPPER&day=2026-10-29",
        "/supply/forecast?material=CAP&fromDate=2026-10-30&toDate=2026-11-01"
    })
    void allRoutesHaveConsistentEnvelope(String route) throws Exception {
        mvc.perform(get("/api/v1"+route))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.code").value("SUCCESS"))
            .andExpect(jsonPath("$.meta.solution").value("A"))
            .andExpect(jsonPath("$.meta.source").value("mock"))
            .andExpect(jsonPath("$.timestamp").exists());
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "/production/lines/L1/oee",
        "/production/lines/L1/oee?day=invalid",
        "/production/lines/L4/oee?day=2026-10-29",
        "/production/lines/L1/oee?day=2026-10-29&solution=plant",
        "/production/lines/L1/oee?day=2026-10-29&limit=0",
        "/production/lines/L1/oee?day=2026-10-29&limit=501",
        "/production/lines/L1/oee?day=2026-10-29&from=2026-10-29T03:00:00Z",
        "/production/lines/L1/oee?day=2026-10-29&from=2026-10-28T00:00:00Z&to=2026-10-29T03:00:00Z",
        "/production/lines/L1/oee?day=2026-10-29&from=2026-10-29T03:00:00Z&to=2026-10-29T02:00:00Z",
        "/maintenance/machines/L1-UNKNOWN/health?day=2026-10-29",
        "/supply/inventory?materials=CAP&materials=CAP",
        "/supply/inventory?materials=",
        "/supply/forecast?material=CAP&fromDate=2026-10-30&toDate=2026-11-02"
    })
    void invalidRequestsHaveSafeFieldErrors(String route) throws Exception {
        mvc.perform(get("/api/v1"+route))
            .andExpect(status().isBadRequest())
            .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
            .andExpect(jsonPath("$.errors[0].field").isNotEmpty());
    }

    @Test
    void aAndBStaySeparateWithoutManufacturingMissingStock() throws Exception {
        mvc.perform(get("/api/v1/supply/inventory?materials=CAP&solution=A"))
            .andExpect(jsonPath("$.data.items[0].qtyOnHand").value(10000.0));
        mvc.perform(get("/api/v1/supply/inventory?materials=CAP&solution=B"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.meta.solution").value("B"))
            .andExpect(jsonPath("$.data.items").isEmpty())
            .andExpect(jsonPath("$.data.missingMaterials[0]").value("CAP"));
    }

    @Test
    void mappingKeepsDatesNullsMapsAndMissingDates() throws Exception {
        mvc.perform(get("/api/v1/quality/batches/BATCH-001/trace"))
            .andExpect(jsonPath("$.data.lots.CAP").value("LOT-001"))
            .andExpect(jsonPath("$.data.endTs").doesNotExist());
        mvc.perform(get("/api/v1/supply/forecast?material=CAP&fromDate=2026-10-30&toDate=2026-11-01"))
            .andExpect(jsonPath("$.data.items[0].ma7Daily").value(1100.0))
            .andExpect(jsonPath("$.data.missingDates.length()").value(2));
    }

    @Test
    void missingTraceIs404() throws Exception {
        mvc.perform(get("/api/v1/quality/batches/UNKNOWN/trace"))
            .andExpect(status().isNotFound()).andExpect(jsonPath("$.code").value("NOT_FOUND"));
    }

    @Test
    void utcRangeUsesThePlantDayAndUpperBoundIsExclusive() throws Exception {
        mvc.perform(get("/api/v1/production/lines/L1/oee?day=2026-10-29&from=2026-10-28T17:00:00Z&to=2026-10-29T03:00:00Z"))
            .andExpect(status().isOk()).andExpect(jsonPath("$.data.items").isEmpty());
        mvc.perform(get("/api/v1/production/lines/L1/oee?day=2026-10-29&from=2026-10-29T03:00:00Z&to=2026-10-29T17:00:00Z"))
            .andExpect(status().isOk()).andExpect(jsonPath("$.data.items[0].oee").value(0.84645));
    }
}
