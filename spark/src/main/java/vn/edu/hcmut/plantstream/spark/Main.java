package vn.edu.hcmut.plantstream.spark;

import java.util.Map;
import java.util.TreeSet;
import java.util.function.Supplier;
import vn.edu.hcmut.plantstream.spark.jobs.Br1Oee;
import vn.edu.hcmut.plantstream.spark.jobs.Br2StopAlerts;
import vn.edu.hcmut.plantstream.spark.jobs.Br5Defects;
import vn.edu.hcmut.plantstream.spark.jobs.Br6BatchTrace;
import vn.edu.hcmut.plantstream.spark.jobs.RawToParquet;
import vn.edu.hcmut.plantstream.spark.jobs.SeedPrepare;
import vn.edu.hcmut.plantstream.spark.jobs.TemplateJob;

/** Entry point of the spark-jobs jar: {@code spark-submit ... spark-jobs.jar <job>}. */
public final class Main {
  /** Job name (the {@code JOB} of {@code make job}) to job; register new jobs here. */
  private static final Map<String, Supplier<Job>> JOBS = Map.ofEntries(
      Map.entry(TemplateJob.NAME, TemplateJob::new),
      Map.entry(RawToParquet.NAME, RawToParquet::new),
      Map.entry(SeedPrepare.NAME, SeedPrepare::new),
      Map.entry(Br1Oee.NAME, Br1Oee::new),
      Map.entry(Br2StopAlerts.NAME, Br2StopAlerts::new),
      Map.entry(Br5Defects.NAME, Br5Defects::new),
      Map.entry(Br6BatchTrace.NAME, Br6BatchTrace::new));

  private Main() {}

  public static void main(String[] args) throws Exception {
    if (args.length < 1 || !JOBS.containsKey(args[0])) {
      System.err.println("usage: spark/submit.sh <job>; jobs: " + new TreeSet<>(JOBS.keySet()));
      System.exit(2);
    }
    Config.validate();
    JOBS.get(args[0]).get().run(SparkSessions.get(args[0]));
  }
}
