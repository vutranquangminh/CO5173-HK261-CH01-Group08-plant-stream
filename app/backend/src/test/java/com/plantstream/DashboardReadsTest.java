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
import static org.mockito.Mockito.*;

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
    void truncationPreservesNullAndMapsOnlyDtoFields() {
        var row=new StoredRow(Map.of("line","L1","day",day,"oee",0.85,"bottles_total",100L));
        var query=new ReadQuery(Solution.A,day,null,null,1);
        when(repository.series(QueryTable.OEE,"L1",query)).thenReturn(List.of(row,row));
        var result=service.series(QueryTable.OEE,"L1",query,Oee.class);
        assertThat(result.hasMore()).isTrue();
        assertThat(result.items()).hasSize(1);
        assertThat(result.items().getFirst().oee()).isEqualTo(0.85);
        assertThat(result.items().getFirst().availability()).isNull();
    }

    @Test
    void inventoryOnlyReadsRequestedKeysAndReportsMissingIds() {
        when(repository.point(QueryTable.INVENTORY,Solution.B,"CAP")).thenReturn(Optional.of(new StoredRow(Map.of("material","CAP","qty_on_hand",123.0))));
        when(repository.point(QueryTable.INVENTORY,Solution.B,"UNKNOWN")).thenReturn(Optional.empty());
        var result=service.inventory(Solution.B,List.of("UNKNOWN","CAP"));
        assertThat(result.missingMaterials()).containsExactly("UNKNOWN");
        assertThat(result.items().getFirst().qtyOnHand()).isEqualTo(123.0);
        verify(repository).point(QueryTable.INVENTORY,Solution.B,"UNKNOWN");
        verify(repository).point(QueryTable.INVENTORY,Solution.B,"CAP");
        verifyNoMoreInteractions(repository);
    }

    @Test
    void emptyForecastListsEveryRequestedDateWithoutZeroFilling() {
        when(repository.forecast(Solution.A,"CAP",day,day.plusDays(2))).thenReturn(List.of());
        var result=service.forecast(Solution.A,"CAP",day,day.plusDays(2));
        assertThat(result.items()).isEmpty();
        assertThat(result.missingDates()).containsExactly(day,day.plusDays(1),day.plusDays(2));
    }

    @Test
    void nonexistentPlanVersionHasNoSyntheticTimestamp() {
        var requested=Instant.parse("2026-10-29T03:00:00Z");
        when(repository.repairPlan(Solution.A,day,requested)).thenReturn(List.of());
        var result=service.repairPlan(Solution.A,day,requested);
        assertThat(result.planTs()).isNull();
        assertThat(result.items()).isEmpty();
    }
}
