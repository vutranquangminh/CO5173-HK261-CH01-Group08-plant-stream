package vn.edu.hcmut.plantstream.simulator;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;

/**
 * Writes {@code <dir>/<topic>.jsonl}, one JSON record per line, keeping at most {@code limit} records per topic
 * (0 = all). Used for {@code contracts/samples/} and for the frozen evaluation fixtures.
 */
final class JsonlSink implements Sink {
  private final Path dir;
  private final long limit;
  private final Map<String, BufferedWriter> writers = new TreeMap<>();
  private final Map<String, Long> written = new TreeMap<>();

  JsonlSink(Path dir, long limit) throws IOException {
    this.dir = dir;
    this.limit = limit;
    Files.createDirectories(dir);
  }

  @Override
  public boolean send(String topic, String key, String value) {
    long count = written.getOrDefault(topic, 0L);
    if (limit > 0 && count >= limit) {
      return false;
    }
    try {
      BufferedWriter writer = writers.get(topic);
      if (writer == null) {
        writer = Files.newBufferedWriter(dir.resolve(topic + ".jsonl"), StandardCharsets.UTF_8);
        writers.put(topic, writer);
      }
      writer.write(value);
      writer.write('\n');
    } catch (IOException e) {
      throw new IllegalStateException("cannot write " + topic + ".jsonl", e);
    }
    written.put(topic, count + 1);
    return true;
  }

  @Override
  public void flush() throws IOException {
    for (BufferedWriter writer : writers.values()) {
      writer.flush();
    }
  }

  @Override
  public Map<String, String> files() throws IOException {
    flush();
    Map<String, String> hashes = new TreeMap<>();
    for (String topic : writers.keySet()) {
      String name = topic + ".jsonl";
      hashes.put(name, sha256(dir.resolve(name)));
    }
    return hashes;
  }

  @Override
  public void close() throws IOException {
    for (BufferedWriter writer : writers.values()) {
      writer.close();
    }
  }

  static String sha256(Path file) throws IOException {
    try (InputStream in = Files.newInputStream(file)) {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      byte[] buffer = new byte[8192];
      for (int n = in.read(buffer); n > 0; n = in.read(buffer)) {
        digest.update(buffer, 0, n);
      }
      return HexFormat.of().formatHex(digest.digest());
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
