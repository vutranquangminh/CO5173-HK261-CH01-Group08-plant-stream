package vn.edu.hcmut.plantstream.spark;

import java.util.Map;
import java.util.TreeSet;
import java.util.function.Supplier;
import vn.edu.hcmut.plantstream.spark.jobs.Br3Baseline;
import vn.edu.hcmut.plantstream.spark.jobs.Br3MachineHealth;
import vn.edu.hcmut.plantstream.spark.jobs.Br4MaintenanceLog;
import vn.edu.hcmut.plantstream.spark.jobs.Br4RepairPlan;
import vn.edu.hcmut.plantstream.spark.jobs.Br1Oee;
import vn.edu.hcmut.plantstream.spark.jobs.Br2StopAlerts;
import vn.edu.hcmut.plantstream.spark.jobs.Br5Defects;
import vn.edu.hcmut.plantstream.spark.jobs.Br6BatchTrace;
import vn.edu.hcmut.plantstream.spark.jobs.CorrectnessCheck;
import vn.edu.hcmut.plantstream.spark.jobs.GoldDaily;
import vn.edu.hcmut.plantstream.spark.jobs.JobGroup;
import vn.edu.hcmut.plantstream.spark.jobs.RawToParquet;
import vn.edu.hcmut.plantstream.spark.jobs.SeedPrepare;
import vn.edu.hcmut.plantstream.spark.jobs.TemplateJob;
import vn.edu.hcmut.plantstream.spark.jobs.MaterialShortage;
import vn.edu.hcmut.plantstream.spark.jobs.MaterialForecast;
import vn.edu.hcmut.plantstream.spark.jobs.SupplyRegression;

/** Entry point of the spark-jobs jar: {@code spark-submit ... spark-jobs.jar <job>}. */
public final class Main {
  /** Job name (the {@code JOB} of {@code make job}) to job; register new jobs here. */
  private static final Map<String, Supplier<Job>> JOBS = Map.ofEntries(
      Map.entry(TemplateJob.NAME, TemplateJob::new),
      Map.entry(RawToParquet.NAME, RawToParquet::new),
      Map.entry(SeedPrepare.NAME, SeedPrepare::new),
      Map.entry(Br1Oee.NAME, Br1Oee::new),
      Map.entry(Br2StopAlerts.NAME, Br2StopAlerts::new),
      Map.entry(CorrectnessCheck.NAME, CorrectnessCheck::new),
      Map.entry(Br3Baseline.NAME, Br3Baseline::new),
      Map.entry(Br3MachineHealth.NAME, Br3MachineHealth::new),
      Map.entry(Br4MaintenanceLog.NAME, Br4MaintenanceLog::new),
      Map.entry(Br4RepairPlan.NAME, Br4RepairPlan::new),
      Map.entry(Br5Defects.NAME, Br5Defects::new),
      Map.entry(Br6BatchTrace.NAME, Br6BatchTrace::new),
      Map.entry(JobGroup.NAME, JobGroup::new),
      Map.entry(GoldDaily.NAME, GoldDaily::new),
      Map.entry(MaterialShortage.NAME, MaterialShortage::new),
      Map.entry(MaterialForecast.NAME, MaterialForecast::new),
      Map.entry(SupplyRegression.NAME, SupplyRegression::new));

  private Main() {}

  /** A new instance of the registered job {@code name}, or null when no job has that name. */
  public static Job job(String name) {
    Supplier<Job> job = JOBS.get(name);
    return job == null ? null : job.get();
  }

  public static void main(String[] args) throws Exception {
    if (args.length < 1 || !JOBS.containsKey(args[0])) {
      System.err.println("usage: spark/submit.sh <job>; jobs: " + new TreeSet<>(JOBS.keySet()));
      System.exit(2);
    }
    Config.validate();
    JOBS.get(args[0]).get().run(SparkSessions.get(args[0]));
  }
}
