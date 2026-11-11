package com.plantstream;

import com.plantstream.common.QueryValidator;
import com.plantstream.exception.BadRequestException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

class QueryValidatorTest {
    private final QueryValidator validator = new QueryValidator();
    private static final LocalDate DAY = LocalDate.of(2026, 10, 29);

    static Stream<String> invalidIdentifiers() {
        return Stream.of(null, "", " ", " CAP", "CAP ", "X".repeat(129));
    }

    @ParameterizedTest(name = "{displayName} [identifier={0}]")
    @MethodSource("invalidIdentifiers")
    void givenNullBlankPaddedOrOverlongIdentifier_whenValidatingId_thenRejectsNamedField(String identifier) {
        // Given: an identifier outside the documented length/whitespace contract.
        String field = "material";

        // When
        var error = catchThrowableOfType(() -> validator.id(field, identifier), BadRequestException.class);

        // Then
        assertThat(error).isNotNull();
        assertThat(error.field()).isEqualTo(field);
    }

    @Test
    void givenIdentifierAt128CharacterLimit_whenValidatingId_thenPreservesValue() {
        // Given
        String identifier = "X".repeat(128);

        // When
        String result = validator.id("material", identifier);

        // Then
        assertThat(result).isEqualTo(identifier);
    }

    static Stream<List<String>> invalidMaterialLists() {
        return Stream.of(null, List.of(), IntStream.rangeClosed(1, 21).mapToObj(i -> "M" + i).toList());
    }

    @ParameterizedTest(name = "{displayName} [materials={0}]")
    @MethodSource("invalidMaterialLists")
    void givenMissingEmptyOrOversizedMaterialList_whenValidatingInventoryKeys_thenRejectsMaterials(List<String> materials) {
        // Given: no keys, or more than the bounded point-read contract permits.

        // When
        var error = catchThrowableOfType(() -> validator.materials(materials), BadRequestException.class);

        // Then
        assertThat(error).isNotNull();
        assertThat(error.field()).isEqualTo("materials");
    }

    @Test
    void givenTwentyUniqueMaterials_whenValidatingInventoryKeys_thenAcceptsUpperBoundary() {
        // Given
        var materials = IntStream.rangeClosed(1, 20).mapToObj(i -> "M" + i).toList();

        // When
        var result = validator.materials(materials);

        // Then
        assertThat(result).containsExactlyElementsOf(materials);
    }

    @Test
    void givenMissingDay_whenValidatingSeries_thenRejectsDayInsteadOfChoosingToday() {
        // Given
        LocalDate missingDay = null;

        // When
        var error = catchThrowableOfType(
                () -> validator.series("A", missingDay, null, null, 60), BadRequestException.class);

        // Then
        assertThat(error).isNotNull();
        assertThat(error.field()).isEqualTo("day");
    }

    @Test
    void givenToWithoutFrom_whenValidatingSeriesRange_thenRejectsUnpairedRange() {
        // Given
        var to = OffsetDateTime.parse("2026-10-29T10:00:00+07:00");

        // When
        var error = catchThrowableOfType(
                () -> validator.series("A", DAY, null, to, 60), BadRequestException.class);

        // Then
        assertThat(error).isNotNull();
        assertThat(error.field()).isEqualTo("from");
    }

    @Test
    void givenRangeEndingAfterPlantMidnight_whenValidatingSeriesRange_thenRejectsCrossDayRead() {
        // Given
        var from = OffsetDateTime.parse("2026-10-29T23:00:00+07:00");
        var to = OffsetDateTime.parse("2026-10-30T00:00:01+07:00");

        // When
        var error = catchThrowableOfType(
                () -> validator.series("A", DAY, from, to, 60), BadRequestException.class);

        // Then
        assertThat(error).isNotNull();
        assertThat(error.field()).isEqualTo("from");
    }

    static Stream<Arguments> invalidForecastDates() {
        return Stream.of(Arguments.of(null, DAY), Arguments.of(DAY, null), Arguments.of(DAY, DAY.minusDays(1)));
    }

    @ParameterizedTest(name = "{displayName} [from={0}, to={1}]")
    @MethodSource("invalidForecastDates")
    void givenMissingOrReversedForecastDates_whenValidatingRange_thenRejectsFromDate(LocalDate from, LocalDate to) {
        // Given: forecast bounds are missing or not increasing.

        // When
        var error = catchThrowableOfType(() -> validator.forecastDates(from, to), BadRequestException.class);

        // Then
        assertThat(error).isNotNull();
        assertThat(error.field()).isEqualTo("fromDate");
    }
}
