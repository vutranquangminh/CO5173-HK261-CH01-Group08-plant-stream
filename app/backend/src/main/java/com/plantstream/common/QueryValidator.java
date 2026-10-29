package com.plantstream.common;
import com.plantstream.dto.ReadQuery;
import com.plantstream.exception.BadRequestException;
import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.*;
import org.springframework.stereotype.Component;

@Component
public class QueryValidator {
    public static final ZoneId PLANT_ZONE = ZoneId.of("Asia/Ho_Chi_Minh");
    public String id(String field, String value) {
        if (value == null || value.isBlank() || value.length() > 128 || !value.equals(value.strip()))
            throw new BadRequestException(field, "Must contain 1 to 128 characters without surrounding whitespace");
        return value;
    }
    public String line(String value) {
        if (!id("line", value).matches("L[123]")) throw new BadRequestException("line", "Must be L1, L2 or L3");
        return value;
    }
    public String machine(String value) {
        if (!id("machineId", value).matches("L[123]-(MIXER|FILLER|CAPPER|LABELER)"))
            throw new BadRequestException("machineId", "Unknown machine");
        return value;
    }
    public ReadQuery series(String solution, LocalDate day, OffsetDateTime from, OffsetDateTime to, int limit) {
        Solution selected = Solution.parse(solution);
        if (day == null) throw new BadRequestException("day", "Required parameter");
        if (limit < 1 || limit > 500) throw new BadRequestException("limit", "Must be between 1 and 500");
        if ((from == null) != (to == null)) throw new BadRequestException("from", "from and to must be provided together");
        Instant start = day.atStartOfDay(PLANT_ZONE).toInstant();
        Instant end = day.plusDays(1).atStartOfDay(PLANT_ZONE).toInstant();
        if (from != null && (from.toInstant().isBefore(start) || to.toInstant().isAfter(end) || !from.isBefore(to)))
            throw new BadRequestException("from", "Range must be increasing and contained in the selected plant day");
        return new ReadQuery(selected, day, from == null ? null : from.toInstant(), to == null ? null : to.toInstant(), limit);
    }
    public List<String> materials(List<String> values) {
        if (values == null || values.isEmpty() || values.size() > 20)
            throw new BadRequestException("materials", "Provide 1 to 20 unique material IDs");
        values.forEach(v -> id("materials", v));
        if (new HashSet<>(values).size() != values.size()) throw new BadRequestException("materials", "Duplicate material IDs");
        return List.copyOf(values);
    }
    public void forecastDates(LocalDate from, LocalDate to) {
        if (from == null || to == null || to.isBefore(from) || ChronoUnit.DAYS.between(from, to) > 2)
            throw new BadRequestException("fromDate", "Provide an inclusive range of 1 to 3 days");
    }
}
