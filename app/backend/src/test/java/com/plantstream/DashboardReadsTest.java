package com.plantstream;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.plantstream.common.*;
import com.plantstream.dto.*;
import com.plantstream.dto.DashboardDtos.Oee;
import com.plantstream.entity.StoredRow;
import com.plantstream.mapper.DashboardMapper;
import com.plantstream.repository.*;
import com.plantstream.service.DashboardReads;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import java.time.*;
import java.util.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.BDDMockito.*;

@ExtendWith(MockitoExtension.class)
class DashboardReadsTest {
    @Mock private DashboardRepository repository;
    private DashboardReads service;
    private final LocalDate day=LocalDate.of(2026,10,29);

    @BeforeEach
    void setUp() {
        service=new DashboardReads(repository,new DashboardMapper(new ObjectMapper().findAndRegisterModules()),new QueryValidator());
    }

    @Test
    void givenMoreOeeRowsThanLimit_whenReadingSeries_thenTruncatesRowsAndPreservesNullMetrics() {
        // Given
        var row=new StoredRow(Map.of("line","L1","day",day,"oee",0.85,"bottles_total",100L));
        var query=new ReadQuery(Solution.A,day,null,null,1);
        given(repository.series(QueryTable.OEE,"L1",query)).willReturn(List.of(row,row));

        // When
        var result=service.series(QueryTable.OEE,"L1",query,Oee.class);

        // Then
        assertThat(result.hasMore()).isTrue();
        assertThat(result.items()).hasSize(1);
        assertThat(result.items().getFirst().oee()).isEqualTo(0.85);
        assertThat(result.items().getFirst().availability()).isNull();
    }

    @Test
    void givenExistingCapAndMissingMaterial_whenReadingInventory_thenReadsOnlyRequestedKeysAndReportsMissingMaterial() {
        // Given
        given(repository.point(QueryTable.INVENTORY,Solution.B,"CAP")).willReturn(Optional.of(new StoredRow(Map.of("material","CAP","qty_on_hand",123.0))));
        given(repository.point(QueryTable.INVENTORY,Solution.B,"UNKNOWN")).willReturn(Optional.empty());

        // When
        var result=service.inventory(Solution.B,List.of("UNKNOWN","CAP"));

        // Then
        assertThat(result.missingMaterials()).containsExactly("UNKNOWN");
        assertThat(result.items().getFirst().qtyOnHand()).isEqualTo(123.0);
        then(repository).should().point(QueryTable.INVENTORY,Solution.B,"UNKNOWN");
        then(repository).should().point(QueryTable.INVENTORY,Solution.B,"CAP");
        then(repository).shouldHaveNoMoreInteractions();
    }

    @Test
    void givenNoStoredForecast_whenReadingThreeDates_thenReportsAllDatesMissingWithoutInventingValues() {
        // Given
        given(repository.forecast(Solution.A,"CAP",day,day.plusDays(2))).willReturn(List.of());

        // When
        var result=service.forecast(Solution.A,"CAP",day,day.plusDays(2));

        // Then
        assertThat(result.items()).isEmpty();
        assertThat(result.missingDates()).containsExactly(day,day.plusDays(1),day.plusDays(2));
    }

    @Test
    void givenMissingRepairPlanVersion_whenReadingPlan_thenReturnsEmptyItemsAndNullPlanTimestamp() {
        // Given
        var requested=Instant.parse("2026-10-29T03:00:00Z");
        given(repository.repairPlan(Solution.A,day,requested)).willReturn(List.of());

        // When
        var result=service.repairPlan(Solution.A,day,requested);

        // Then
        assertThat(result.planTs()).isNull();
        assertThat(result.items()).isEmpty();
    }
}
