package vn.edu.hcmut.plantstream.spark.jobs;

import org.apache.spark.sql.SparkSession;
import vn.edu.hcmut.plantstream.spark.Job;

/** BR8: seven complete plant days -> three MA7 forecast days and lead-time-aware reorder date. */
public final class MaterialForecast implements Job {
  public static final String NAME="material_forecast";
  @Override public void run(SparkSession spark) throws Exception { MaterialShortage.run(spark,true); }
}
