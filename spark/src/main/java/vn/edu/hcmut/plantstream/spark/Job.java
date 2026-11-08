package vn.edu.hcmut.plantstream.spark;

import org.apache.spark.sql.SparkSession;

/** One Spark job, registered by name in {@link Main}. */
public interface Job {
  void run(SparkSession spark) throws Exception;
}
