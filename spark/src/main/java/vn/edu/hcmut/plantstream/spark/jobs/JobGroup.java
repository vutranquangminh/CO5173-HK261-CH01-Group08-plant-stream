package vn.edu.hcmut.plantstream.spark.jobs;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.spark.sql.SparkSession;
import vn.edu.hcmut.plantstream.spark.Config;
import vn.edu.hcmut.plantstream.spark.Job;
import vn.edu.hcmut.plantstream.spark.Main;

/**
 * Several registered jobs in one Spark application, so the demo stack needs one Spark JVM instead of one per job
 * (#1). {@code GROUP_JOBS} lists them, comma-separated. A name that is not registered in {@code Main} is skipped, so
 * the list can name jobs that are not merged yet.
 *
 * <ul>
 *   <li>Stream mode: every job starts its queries in its own thread on the shared session. The group runs until a
 *       query stops, because each job waits on the same query manager; the container then restarts it.
 *   <li>Batch mode: the jobs run one after the other in list order, so a job can read what the previous one wrote
 *       (for example {@code br3_baseline} before {@code br4_repair_plan}).
 * </ul>
 */
public final class JobGroup implements Job {
  public static final String NAME = "group";

  /** The names of {@code spec}, trimmed, without duplicates and without the group itself. */
  static List<String> names(String spec) {
    Set<String> names = new LinkedHashSet<>();
    for (String name : spec.split(",")) {
      String trimmed = name.trim();
      if (!trimmed.isEmpty() && !trimmed.equals(NAME)) {
        names.add(trimmed);
      }
    }
    return new ArrayList<>(names);
  }

  @Override
  public void run(SparkSession spark) throws Exception {
    Map<String, Job> jobs = new LinkedHashMap<>();
    for (String name : names(Config.env("GROUP_JOBS", ""))) {
      Job job = Main.job(name);
      if (job == null) {
        System.out.printf("%s: skipping %s, not registered in this jar%n", NAME, name);
      } else {
        jobs.put(name, job);
      }
    }
    System.out.printf("%s: %s in %s mode%n", NAME, jobs.keySet(), Config.RUN_MODE);
    runAll(spark, jobs, Config.isBatch());
  }

  /** Batch: in order, stopping at the first failure. Stream: all at once, until one of them stops. */
  static void runAll(SparkSession spark, Map<String, Job> jobs, boolean batch) throws Exception {
    if (batch) {
      for (Job job : jobs.values()) {
        job.run(spark);
      }
      return;
    }
    AtomicReference<Throwable> failure = new AtomicReference<>();
    CountDownLatch finished = new CountDownLatch(jobs.size());
    List<Thread> threads = new ArrayList<>();
    for (Map.Entry<String, Job> job : jobs.entrySet()) {
      Thread thread = new Thread(() -> {
        try {
          job.getValue().run(spark);
        } catch (Throwable e) {
          failure.compareAndSet(null, e);
        } finally {
          finished.countDown();
        }
      }, NAME + ":" + job.getKey());
      thread.setDaemon(true);
      thread.start();
      threads.add(thread);
    }
    // A failed starter must not be hidden forever by another job awaiting an active streaming query.
    while (!finished.await(100, TimeUnit.MILLISECONDS) && failure.get()==null) { }
    if (failure.get() != null) {
      for (Thread thread:threads) thread.interrupt();
      throw new IllegalStateException(NAME + ": a job stopped with an error", failure.get());
    }
  }
}
