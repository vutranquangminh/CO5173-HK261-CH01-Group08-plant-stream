package vn.edu.hcmut.plantstream.tools;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BatchBSchedulerTest {
  @Test
  void rejectsUnknownJobsAndUnsafeTables() {
    assertEquals(new BatchBScheduler.Spec("br5_defects", List.of("defect_rate", "alerts")),
        BatchBScheduler.parseSpec("br5_defects:defect_rate,alerts"));
    assertThrows(IllegalArgumentException.class, () -> BatchBScheduler.parseSpec("raw_to_parquet:alerts"));
    assertThrows(IllegalArgumentException.class, () -> BatchBScheduler.parseSpec("br5_defects:alerts;DROP"));
    assertThrows(IllegalArgumentException.class, () -> BatchBScheduler.parseSpec("br5_defects:"));
  }

  @Test
  void strictCqlCount() {
    assertEquals(7, BatchBScheduler.parseCount(" count\n-------\n     7\n\n(1 rows)\n"));
    assertThrows(IllegalArgumentException.class, () -> BatchBScheduler.parseCount("7"));
    assertThrows(IllegalArgumentException.class, () -> BatchBScheduler.parseCount(" count ---- 7 (2 rows)"));
  }

  @Test
  void failedCycleAppendsEvidenceAndNeverStartsOverlappingJobs(@TempDir Path dir) throws Exception {
    Path output = dir.resolve("cycles.jsonl");
    int failures = BatchBScheduler.schedule(dir, List.of(new BatchBScheduler.Spec("br5_defects",
        List.of("defect_rate"))), 1, 2, output);
    assertEquals(2, failures);
    List<String> lines = Files.readAllLines(output);
    assertEquals(2, lines.size());
    assertTrue(lines.get(0).contains("\"success\":false"));
    assertTrue(lines.get(1).contains("\"cycle\":2"));
  }
}