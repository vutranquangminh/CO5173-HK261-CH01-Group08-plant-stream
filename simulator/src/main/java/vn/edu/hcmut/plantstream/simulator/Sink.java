package vn.edu.hcmut.plantstream.simulator;

import java.io.IOException;
import java.util.Map;

/** Where records go: Kafka for live runs, JSONL files for samples and frozen fixtures. */
interface Sink extends AutoCloseable {
  /** Sends one record; false when the sink dropped it on purpose (a JSONL topic reached its limit). */
  boolean send(String topic, String key, String value);

  /** Blocks until every record sent so far is stored. */
  void flush() throws IOException;

  /** SHA-256 per written file, for the manifest; empty for Kafka. */
  default Map<String, String> files() throws IOException {
    return Map.of();
  }

  @Override
  void close() throws IOException;
}
