package com.plantstream;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.plantstream.common.Solution;
import com.plantstream.repository.CassandraSessionProvider;
import com.plantstream.repository.DashboardHistory;
import com.plantstream.service.LiveSelection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.beans.factory.ObjectProvider;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class DashboardHistoryTest {
    private static final Instant AT = Instant.parse("2026-10-30T01:00:00Z");
    private static final LiveSelection SELECTION = new LiveSelection("supply", Solution.A,
            LocalDate.of(2026, 10, 30), "L1", "L1-CAPPER", "CAP", "BATCH-001");

    @Mock private ObjectProvider<CassandraSessionProvider> providers;
    @Mock private CassandraSessionProvider sessions;
    @Mock private CqlSession session;
    @Mock private PreparedStatement prepared;
    @Mock private BoundStatement bound;
    @Mock private ResultSet rows;
    @Mock private Row row;

    private DashboardHistory history() {
        return new DashboardHistory(providers, new ObjectMapper());
    }

    private void givenCassandra() {
        given(providers.getIfAvailable()).willReturn(sessions);
        given(sessions.get()).willReturn(session);
        given(session.prepare(anyString())).willReturn(prepared);
        given(prepared.bind(any(Object[].class))).willReturn(bound);
        given(session.execute(bound)).willReturn(rows);
    }

    @Test
    void givenNoCassandra_whenUsingHistory_thenItIsDisabledAndEmpty() {
        // Given
        given(providers.getIfAvailable()).willReturn(null);
        var history = history();

        // When
        history.save(SELECTION, "{}", AT);

        // Then
        assertThat(history.enabled()).isFalse();
        assertThat(history.read(SELECTION, 10)).isEmpty();
    }

    @Test
    void givenCassandra_whenSavingTwice_thenStatementIsPreparedOnce() {
        // Given
        givenCassandra();
        var history = history();

        // When
        history.save(SELECTION, "{\"qty\":1}", AT);
        history.save(SELECTION, "{\"qty\":2}", AT);

        // Then
        assertThat(history.enabled()).isTrue();
        verify(session, times(1)).prepare(anyString());
        verify(session, times(2)).execute(bound);
    }

    @Test
    void givenStoredSnapshot_whenReading_thenPayloadIsParsed() {
        // Given
        givenCassandra();
        given(rows.iterator()).willReturn(List.of(row).iterator());
        given(row.getInstant("recorded_at")).willReturn(AT);
        given(row.getString("payload")).willReturn("{\"qty\":1}");

        // When
        var entries = history().read(SELECTION, 10);

        // Then
        assertThat(entries).hasSize(1);
        assertThat(entries.get(0).recordedAt()).isEqualTo(AT);
        assertThat(entries.get(0).payload().get("qty").asInt()).isEqualTo(1);
    }

    @Test
    void givenCorruptSnapshot_whenReading_thenFailsLoudly() {
        // Given
        givenCassandra();
        given(rows.iterator()).willReturn(List.of(row).iterator());
        given(row.getInstant("recorded_at")).willReturn(AT);
        given(row.getString("payload")).willReturn("{not json");

        // When / Then
        assertThatThrownBy(() -> history().read(SELECTION, 10))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Invalid history payload");
    }
}
