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
    @ValueSource(strings = {" CAP", "CAP ", "CAP, LABEL", "CAP,"})
    void givenPaddedOrEmptyMaterialToken_whenBindingQueryList_thenRejectsOriginalInput(String materials) throws Exception {
        mvc.perform(get("/api/v1/supply/inventory").param("materials", materials))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));
    }

    @Test
    void givenPaddedRepeatedMaterial_whenReadingInventory_thenRejectsInput() throws Exception {
        mvc.perform(get("/api/v1/supply/inventory").param("materials", "CAP", " LABEL"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void givenUnpaddedCommaSeparatedMaterials_whenReadingInventory_thenKeepsSupportedQueryFormat() throws Exception {
        mvc.perform(get("/api/v1/supply/inventory").param("materials", "CAP,BOTTLE"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("SUCCESS"));
    }

    @ParameterizedTest(name = "{displayName} [route={0}]")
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
    void givenMockDataAndValidRoute_whenReadingDashboard_thenReturnsSuccessEnvelopeWithMockSource(String route) throws Exception {
        // Given: the mock profile provides data for the requested dashboard route.
        var request = get("/api/v1" + route);

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("SUCCESS"))
                .andExpect(jsonPath("$.meta.solution").value("A"))
                .andExpect(jsonPath("$.meta.source").value("mock"))
                .andExpect(jsonPath("$.timestamp").exists());
    }

    @Test
    void givenMissingDay_whenReadingOee_thenReturns400WithFieldError() throws Exception {
        // Given: the request contains the invalid input described by the scenario name.
        var request = get("/api/v1/production/lines/L1/oee");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.errors[0].field").isNotEmpty());
    }

    @Test
    void givenMalformedDay_whenReadingOee_thenReturns400WithFieldError() throws Exception {
        // Given: the request contains the invalid input described by the scenario name.
        var request = get("/api/v1/production/lines/L1/oee?day=invalid");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.errors[0].field").isNotEmpty());
    }

    @Test
    void givenUnknownLine_whenReadingOee_thenReturns400WithFieldError() throws Exception {
        // Given: the request contains the invalid input described by the scenario name.
        var request = get("/api/v1/production/lines/L4/oee?day=2026-10-29");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.errors[0].field").isNotEmpty());
    }

    @Test
    void givenUnsupportedSolution_whenReadingOee_thenReturns400WithFieldError() throws Exception {
        // Given: the request contains the invalid input described by the scenario name.
        var request = get("/api/v1/production/lines/L1/oee?day=2026-10-29&solution=plant");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.errors[0].field").isNotEmpty());
    }

    @Test
    void givenZeroLimit_whenReadingOee_thenReturns400WithFieldError() throws Exception {
        // Given: the request contains the invalid input described by the scenario name.
        var request = get("/api/v1/production/lines/L1/oee?day=2026-10-29&limit=0");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.errors[0].field").isNotEmpty());
    }

    @Test
    void givenLimitAbove500_whenReadingOee_thenReturns400WithFieldError() throws Exception {
        // Given: the request contains the invalid input described by the scenario name.
        var request = get("/api/v1/production/lines/L1/oee?day=2026-10-29&limit=501");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.errors[0].field").isNotEmpty());
    }

    @Test
    void givenFromWithoutTo_whenReadingOeeRange_thenReturns400WithFieldError() throws Exception {
        // Given: the request contains the invalid input described by the scenario name.
        var request = get("/api/v1/production/lines/L1/oee?day=2026-10-29&from=2026-10-29T03:00:00Z");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.errors[0].field").isNotEmpty());
    }

    @Test
    void givenRangeOutsidePlantDay_whenReadingOeeRange_thenReturns400WithFieldError() throws Exception {
        // Given: the request contains the invalid input described by the scenario name.
        var request = get("/api/v1/production/lines/L1/oee?day=2026-10-29&from=2026-10-28T00:00:00Z&to=2026-10-29T03:00:00Z");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.errors[0].field").isNotEmpty());
    }

    @Test
    void givenReversedRange_whenReadingOeeRange_thenReturns400WithFieldError() throws Exception {
        // Given: the request contains the invalid input described by the scenario name.
        var request = get("/api/v1/production/lines/L1/oee?day=2026-10-29&from=2026-10-29T03:00:00Z&to=2026-10-29T02:00:00Z");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.errors[0].field").isNotEmpty());
    }

    @Test
    void givenUnknownMachine_whenReadingHealth_thenReturns400WithFieldError() throws Exception {
        // Given: the request contains the invalid input described by the scenario name.
        var request = get("/api/v1/maintenance/machines/L1-UNKNOWN/health?day=2026-10-29");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.errors[0].field").isNotEmpty());
    }

    @Test
    void givenDuplicateMaterials_whenReadingInventory_thenReturns400WithFieldError() throws Exception {
        // Given: the request contains the invalid input described by the scenario name.
        var request = get("/api/v1/supply/inventory?materials=CAP&materials=CAP");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.errors[0].field").isNotEmpty());
    }

    @Test
    void givenEmptyMaterial_whenReadingInventory_thenReturns400WithFieldError() throws Exception {
        // Given: the request contains the invalid input described by the scenario name.
        var request = get("/api/v1/supply/inventory?materials=");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.errors[0].field").isNotEmpty());
    }

    @Test
    void givenForecastRangeLongerThanThreeDays_whenReadingForecast_thenReturns400WithFieldError() throws Exception {
        // Given: the request contains the invalid input described by the scenario name.
        var request = get("/api/v1/supply/forecast?material=CAP&fromDate=2026-10-30&toDate=2026-11-02");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.errors[0].field").isNotEmpty());
    }

    @Test
    void givenCapStockInSolutionA_whenReadingInventory_thenReturnsStoredQuantity() throws Exception {
        // Given: solution A has a CAP snapshot of 10,000.
        var request = get("/api/v1/supply/inventory?materials=CAP&solution=A");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(jsonPath("$.data.items[0].qtyOnHand").value(10000.0));
    }

    @Test
    void givenCapMissingInSolutionB_whenReadingInventory_thenReportsMissingWithoutUsingSolutionAStock() throws Exception {
        // Given: solution B has no CAP snapshot while A does.
        var request = get("/api/v1/supply/inventory?materials=CAP&solution=B");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isOk())
                .andExpect(jsonPath("$.meta.solution").value("B"))
                .andExpect(jsonPath("$.data.items").isEmpty())
                .andExpect(jsonPath("$.data.missingMaterials[0]").value("CAP"));
    }

    @Test
    void givenOpenBatchWithCapLot_whenReadingTrace_thenPreservesLotMapAndNullEndTime() throws Exception {
        // Given: BATCH-001 is open and references CAP lot LOT-001.
        var request = get("/api/v1/quality/batches/BATCH-001/trace");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(jsonPath("$.data.lots.CAP").value("LOT-001"))
                .andExpect(jsonPath("$.data.endTs").doesNotExist());
    }

    @Test
    void givenOnlyOneForecastDate_whenReadingThreeDates_thenReturnsMeanAndReportsTwoMissingDates() throws Exception {
        // Given: only the first requested date has a stored forecast.
        var request = get("/api/v1/supply/forecast?material=CAP&fromDate=2026-10-30&toDate=2026-11-01");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(jsonPath("$.data.items[0].ma7Daily").value(1100.0))
                .andExpect(jsonPath("$.data.missingDates.length()").value(2));
    }

    @Test
    void givenUnknownBatch_whenReadingTrace_thenReturns404NotFound() throws Exception {
        // Given: the requested batch does not exist.
        var request = get("/api/v1/quality/batches/UNKNOWN/trace");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    }

    @Test
    void givenOeeRowAtRangeEnd_whenReadingUtcRange_thenExcludesUpperBoundary() throws Exception {
        // Given: the OEE row is at 03:00Z, the exclusive upper boundary of the requested plant-day range.
        var request = get("/api/v1/production/lines/L1/oee?day=2026-10-29&from=2026-10-28T17:00:00Z&to=2026-10-29T03:00:00Z");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isOk())
                .andExpect(jsonPath("$.data.items").isEmpty());
    }

    @Test
    void givenOeeRowAtRangeStart_whenReadingUtcRange_thenIncludesLowerBoundaryInPlantDay() throws Exception {
        // Given: the OEE row is at 03:00Z, the inclusive lower boundary inside the requested plant day.
        var request = get("/api/v1/production/lines/L1/oee?day=2026-10-29&from=2026-10-29T03:00:00Z&to=2026-10-29T17:00:00Z");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isOk())
                .andExpect(jsonPath("$.data.items[0].oee").value(0.84645));
    }
}
