package vn.edu.hcmut.plantstream.spark;

/**
 * Configuration from environment variables; the same code runs solutions A and B.
 *
 * <p>Solution A: {@code KEYSPACE=plant RUN_MODE=stream} (processingTime trigger, runs continuously).
 * Solution B: {@code KEYSPACE=plant_b RUN_MODE=batch} (availableNow trigger, run on a schedule, then exits).
 */
public final class Config {
  public static final String KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP", "127.0.0.1:9092");
  public static final String STARTING_OFFSETS = env("STARTING_OFFSETS", "earliest");
  public static final String CASSANDRA_HOST = env("CASSANDRA_HOST", "localhost");
  public static final String CASSANDRA_PORT = env("CASSANDRA_PORT", "9042");
  public static final String KEYSPACE = env("KEYSPACE", "plant");
  public static final String RUN_MODE = env("RUN_MODE", "stream");
  public static final int TRIGGER_SECONDS = Integer.parseInt(env("TRIGGER_SECONDS", "5"));
  public static final String WATERMARK = env("WATERMARK", "30 seconds");
  public static final String PLANT_TZ = env("PLANT_TZ", "Asia/Ho_Chi_Minh");
  public static final int SHUFFLE_PARTITIONS = Integer.parseInt(env("SHUFFLE_PARTITIONS", "4"));
  public static final String CHECKPOINT_ROOT = env("CHECKPOINT_ROOT", "./checkpoints");
  public static final String PARQUET_ROOT = env("PARQUET_ROOT", "./data/raw");

  private Config() {}

  public static void validate() {
    if (!RUN_MODE.equals("stream") && !RUN_MODE.equals("batch")) {
      throw new IllegalArgumentException("RUN_MODE must be 'stream' or 'batch', got '" + RUN_MODE + "'");
    }
  }

  public static boolean isBatch() {
    return RUN_MODE.equals("batch");
  }

  /** Checkpoints are split by keyspace so A and B never share offsets. */
  public static String checkpointDir(String job, String sink) {
    return CHECKPOINT_ROOT + "/" + KEYSPACE + "/" + job + "/" + sink;
  }

  public static String env(String name, String fallback) {
    String value = System.getenv(name);
    return value == null || value.isEmpty() ? fallback : value;
  }
}
