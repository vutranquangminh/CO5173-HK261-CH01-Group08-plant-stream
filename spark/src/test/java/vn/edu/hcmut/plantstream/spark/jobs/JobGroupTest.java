package vn.edu.hcmut.plantstream.spark.jobs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import vn.edu.hcmut.plantstream.spark.Job;
import vn.edu.hcmut.plantstream.spark.Main;

class JobGroupTest {
  @Test
  @org.junit.jupiter.api.Timeout(5)
  void reportsAStarterFailureEvenWhileAnotherJobWaitsIndefinitely() {
    CountDownLatch waiting=new CountDownLatch(1);
    Map<String,Job> jobs=new LinkedHashMap<>();
    jobs.put("waiting",spark->{waiting.countDown(); new CountDownLatch(1).await();});
    jobs.put("broken",spark->{waiting.await();throw new IllegalStateException("starter failed");});
    assertThrows(IllegalStateException.class,()->JobGroup.runAll(null,jobs,false));
  }
  @Test
  void namesAreTrimmedDeduplicatedAndNeverTheGroupItself() {
    assertEquals(List.of("raw_to_parquet", "br1_oee"),
        JobGroup.names(" raw_to_parquet, br1_oee ,,group,br1_oee "));
    assertEquals(List.of(), JobGroup.names(""));
  }

  @Test
  void unknownJobsAreNotRegistered() {
    assertEquals(null, Main.job("br99_not_merged_yet"));
    assertTrue(Main.job("raw_to_parquet") instanceof RawToParquet);
  }

  @Test
  void batchModeRunsTheJobsInListOrder() throws Exception {
    List<String> order = new CopyOnWriteArrayList<>();
    Map<String, Job> jobs = new LinkedHashMap<>();
    jobs.put("first", spark -> order.add("first"));
    jobs.put("second", spark -> order.add("second"));
    jobs.put("third", spark -> order.add("third"));

    JobGroup.runAll(null, jobs, true);

    assertEquals(List.of("first", "second", "third"), order);
  }

  @Test
  void streamModeRunsTheJobsTogetherAndReportsAFailure() throws Exception {
    // each job waits until the other one has started: they can only finish if they run at the same time
    CountDownLatch started = new CountDownLatch(2);
    Map<String, Job> together = new LinkedHashMap<>();
    together.put("a", spark -> {
      started.countDown();
      assertTrue(started.await(10, TimeUnit.SECONDS));
    });
    together.put("b", spark -> {
      started.countDown();
      assertTrue(started.await(10, TimeUnit.SECONDS));
    });
    JobGroup.runAll(null, together, false);

    Map<String, Job> failing = Collections.singletonMap("broken", spark -> {
      throw new IllegalStateException("query stopped");
    });
    IllegalStateException error = assertThrows(IllegalStateException.class,
        () -> JobGroup.runAll(null, failing, false));
    assertEquals("query stopped", error.getCause().getMessage());
  }
}
