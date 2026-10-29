package com.plantstream;

import com.plantstream.repository.*;
import com.plantstream.exception.DataSourceUnavailableException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
class ApiFailureTest {
    @Autowired private MockMvc mvc;
    @MockitoBean private DashboardRepository repository;

    @Test
    void databaseFailureReturns503WithoutFallbackOrInternalDetails() throws Exception {
        when(repository.series(any(),anyString(),any())).thenThrow(new DataSourceUnavailableException(new IllegalStateException("SECRET CQL host")));
        mvc.perform(get("/api/v1/production/lines/L1/oee?day=2026-10-29"))
            .andExpect(status().isServiceUnavailable())
            .andExpect(jsonPath("$.code").value("DATA_SOURCE_UNAVAILABLE"))
            .andExpect(content().string(org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("SECRET"))));
    }

    @Test
    void unexpectedFailureReturns500WithoutInternalDetails() throws Exception {
        when(repository.series(any(),anyString(),any())).thenThrow(new IllegalStateException("SECRET internal state"));
        mvc.perform(get("/api/v1/production/lines/L1/oee?day=2026-10-29"))
            .andExpect(status().isInternalServerError())
            .andExpect(jsonPath("$.code").value("INTERNAL_ERROR"))
            .andExpect(content().string(org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("SECRET"))));
    }
}
