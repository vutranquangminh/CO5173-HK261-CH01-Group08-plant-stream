package com.plantstream;

import com.datastax.oss.driver.api.core.DriverException;
import com.plantstream.common.Solution;
import com.plantstream.dto.ReadQuery;
import com.plantstream.exception.DataSourceUnavailableException;
import com.plantstream.repository.CassandraDashboardRepository;
import com.plantstream.repository.CassandraSessionProvider;
import com.plantstream.repository.QueryTable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.LocalDate;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.mockito.BDDMockito.*;

@ExtendWith(MockitoExtension.class)
class CassandraRepositoryFailureTest {
    @Mock private CassandraSessionProvider sessions;
    private CassandraDashboardRepository repository;

    @BeforeEach
    void setUpRepository() {
        repository = new CassandraDashboardRepository(sessions);
    }

    @ParameterizedTest(name = "{displayName} [table={0}]")
    @EnumSource(value = QueryTable.class, names = {"REPAIR", "TRACE", "INVENTORY", "FORECAST"})
    void givenNonSeriesTable_whenReadingTimeSeries_thenRejectsBeforeAccessingCassandra(QueryTable table) {
        // Given
        var query = new ReadQuery(Solution.A, LocalDate.of(2026, 10, 29), null, null, 60);

        // When
        var error = catchThrowableOfType(() -> repository.series(table, "CAP", query), IllegalArgumentException.class);

        // Then
        assertThat(error).hasMessage("Not a time series table");
        then(sessions).shouldHaveNoInteractions();
    }

    @ParameterizedTest(name = "{displayName} [table={0}]")
    @EnumSource(value = QueryTable.class, names = {"OEE", "ALERT", "HEALTH", "REPAIR", "DEFECT", "BOTTLE", "FORECAST"})
    void givenNonPointTable_whenReadingPoint_thenRejectsBeforeAccessingCassandra(QueryTable table) {
        // Given: only inventory and trace support point reads.

        // When
        var error = catchThrowableOfType(
                () -> repository.point(table, Solution.A, "CAP"), IllegalArgumentException.class);

        // Then
        assertThat(error).hasMessage("Not a point table");
        then(sessions).shouldHaveNoInteractions();
    }

    static Stream<RuntimeException> connectionFailures() {
        return Stream.of(new IllegalStateException("Session unavailable"), mock(DriverException.class));
    }

    @ParameterizedTest(name = "{displayName} [failure={0}]")
    @MethodSource("connectionFailures")
    void givenDriverOrSessionFailure_whenReadingInventory_thenWrapsFailureAsDataSourceUnavailable(RuntimeException failure) {
        // Given
        given(sessions.get()).willThrow(failure);

        // When
        var error = catchThrowableOfType(
                () -> repository.point(QueryTable.INVENTORY, Solution.A, "CAP"), DataSourceUnavailableException.class);

        // Then
        assertThat(error).hasCause(failure);
        then(sessions).should().get();
        then(sessions).shouldHaveNoMoreInteractions();
    }
}
