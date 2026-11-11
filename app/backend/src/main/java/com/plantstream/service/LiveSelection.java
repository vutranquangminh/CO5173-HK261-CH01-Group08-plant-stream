package com.plantstream.service;

import com.plantstream.common.*;
import com.plantstream.exception.BadRequestException;
import java.time.LocalDate;
import java.util.Set;

/** Validated identity shared by a stream and its bounded historical snapshots. */
public record LiveSelection(String section, Solution solution, LocalDate day, String line,
                            String machine, String material, String batch) {
    public static LiveSelection of(QueryValidator v, String section, String solution, LocalDate day,
                                   String line, String machine, String material, String batch) {
        if (!Set.of("production", "maintenance", "quality", "supply").contains(section))
            throw new BadRequestException("section", "Unknown dashboard section");
        var q = v.series(solution, day, null, null, 60);
        v.line(line); v.machine(machine); v.id("material",material); v.id("batch",batch);
        // Ignore unrelated screen filters so a changing trace batch cannot split supply/OEE history.
        return new LiveSelection(section, q.solution(), day,
                Set.of("production","quality").contains(section) ? line : "L1",
                section.equals("maintenance") ? machine : "L1-CAPPER",
                section.equals("supply") ? material : "CAP",
                section.equals("quality") ? batch : "BATCH-001");
    }
    public String identity() {
        // Length framing avoids delimiter collisions in user-supplied material/batch IDs.
        return line.length()+":"+line+machine.length()+":"+machine+material.length()+":"+material+batch.length()+":"+batch;
    }
}
