package vn.edu.hcmut.plantstream.spark;

import org.apache.spark.sql.SparkSession;

public final class SparkSessions {
  private SparkSessions() {}

  /**
   * SparkSession configured for Cassandra and the plant time zone.
   *
   * <p>The Kafka and Cassandra connector packages are loaded by {@code spark/submit.sh} ({@code --packages}).
   */
  public static SparkSession get(String appName) {
    SparkSession spark = SparkSession.builder()
        .appName(appName + "[" + Config.KEYSPACE + "/" + Config.RUN_MODE + "]")
        .config("spark.cassandra.connection.host", Config.CASSANDRA_HOST)
        .config("spark.cassandra.connection.port", Config.CASSANDRA_PORT)
        .config("spark.sql.session.timeZone", Config.PLANT_TZ)
        .config("spark.sql.shuffle.partitions", Config.SHUFFLE_PARTITIONS)
        .getOrCreate();
    spark.sparkContext().setLogLevel("WARN");
    return spark;
  }
}
