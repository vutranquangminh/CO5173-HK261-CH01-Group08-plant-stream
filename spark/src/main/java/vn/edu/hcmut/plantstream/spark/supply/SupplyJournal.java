package vn.edu.hcmut.plantstream.spark.supply;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.sql.*;
import java.time.Instant;
import java.util.*;

/** Bounded single-driver SQLite journal, committed before sinks so retries do not consume stock twice. */
public final class SupplyJournal implements AutoCloseable {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final BigInteger MODULUS = BigInteger.ONE.shiftLeft(256);
  private final Connection db;
  private final int limit;
  public record Event(String topic, String key, String value) {}
  public SupplyJournal(Path path, int limit) throws Exception {
    Files.createDirectories(path.toAbsolutePath().getParent());
    Class.forName("org.sqlite.JDBC");
    db = DriverManager.getConnection("jdbc:sqlite:"+path.toAbsolutePath());
    this.limit = limit;
    execute("PRAGMA journal_mode=WAL");
    execute("CREATE TABLE IF NOT EXISTS events(topic TEXT,producer_key TEXT,seq INTEGER,ts REAL,payload TEXT,PRIMARY KEY(topic,producer_key,seq))");
    execute("CREATE INDEX IF NOT EXISTS producer_time_idx ON events(topic,producer_key,ts,seq)");
    execute("CREATE TABLE IF NOT EXISTS last_batch(singleton INTEGER PRIMARY KEY CHECK(singleton=1),batch_id INTEGER,digest TEXT,count INTEGER)");
    execute("CREATE TABLE IF NOT EXISTS journal_clock(singleton INTEGER PRIMARY KEY,ts REAL)");
  }
  private void execute(String sql) throws SQLException { try (Statement s = db.createStatement()) { s.execute(sql); } }
  private static double epoch(Instant instant) { return instant.getEpochSecond()+instant.getNano()/1e9; }
  private static Instant instant(double seconds) {
    long whole = (long)Math.floor(seconds);
    return Instant.ofEpochSecond(whole, Math.round((seconds-whole)*1e9));
  }
  public Instant asOf() throws SQLException {
    try (Statement s=db.createStatement(); ResultSet r=s.executeQuery("SELECT MAX(ts) FROM (SELECT MAX(ts) ts FROM events UNION ALL SELECT ts FROM journal_clock)")) {
      r.next(); double value=r.getDouble(1); return r.wasNull() ? null : instant(value);
    }
  }
  private static Object canonical(JsonNode value) {
    if (value.isObject()) {
      Map<String,Object> fields = new TreeMap<>();
      value.fields().forEachRemaining(e -> fields.put(e.getKey(), canonical(e.getValue())));
      return fields;
    }
    if (value.isArray()) {
      List<Object> items = new ArrayList<>(); value.forEach(v -> items.add(canonical(v))); return items;
    }
    return value;
  }
  public static void validate(Event event, JsonNode value) {
    String field = switch (event.topic) {
      case "erp-inventory" -> "material";
      case "production-plan" -> "line";
      case "sensor-readings" -> "machine_id";
      default -> throw new IllegalArgumentException("unknown supply topic");
    };
    if (event.key == null || !event.key.equals(value.path(field).asText())) throw new IllegalArgumentException("Kafka key does not match topic contract");
    JsonNode seq = value.path("seq_no");
    if (!seq.isIntegralNumber() || !seq.canConvertToLong() || seq.asLong() < 1) throw new IllegalArgumentException("invalid producer sequence");
    SupplyMath.time(value);
    List<String> fields = switch (event.topic) {
      case "erp-inventory" -> List.of("qty_on_hand", "qty_received", "reorder_point");
      case "production-plan" -> List.of("target_bottles");
      default -> List.of("bottle_count");
    };
    for (String name : fields) {
      JsonNode number=value.path(name);
      if (!number.isNumber() || !Double.isFinite(number.asDouble()) || number.asDouble()<0) throw new IllegalArgumentException("invalid "+name);
    }
    if (event.topic.equals("erp-inventory")) {
      JsonNode lead=value.path("lead_time_days");
      if (!lead.isIntegralNumber() || !lead.canConvertToInt() || lead.asInt()<0) throw new IllegalArgumentException("invalid lead time");
    } else {
      if (!value.path("line").asText().matches("L[0-9]+")) throw new IllegalArgumentException("invalid line");
      if (event.topic.equals("production-plan")) {
        if (!List.of("A","B","C").contains(value.path("shift").asText()) || value.path("product").asText().isBlank()
            || !value.path("target_bottles").isIntegralNumber()) throw new IllegalArgumentException("invalid plan");
        SupplyMath.shiftStart(value);
      }
    }
  }
  public void ingest(Iterator<Event> events, long batch) throws Exception {
    db.setAutoCommit(false);
    try {
      Instant previous = asOf();
      Long previousBatch=null; String previousDigest=null; long previousCount=0;
      try (Statement s=db.createStatement(); ResultSet r=s.executeQuery("SELECT batch_id,digest,count FROM last_batch")) {
        if (r.next()) { previousBatch=r.getLong(1); previousDigest=r.getString(2); previousCount=r.getLong(3); }
      }
      if (previousBatch != null && batch < previousBatch) throw new IllegalArgumentException("checkpoint older than journal; restore matching state");
      boolean replay = previousBatch != null && batch == previousBatch;
      BigInteger digest=BigInteger.ZERO; long count=0;
      try (PreparedStatement find=db.prepareStatement("SELECT payload FROM events WHERE topic=? AND producer_key=? AND seq=?");
           PreparedStatement insert=db.prepareStatement("INSERT INTO events VALUES(?,?,?,?,?)")) {
        while (events.hasNext()) {
          Event event=events.next(); JsonNode value=SupplyMath.json(event.value);
          validate(event,value);
          String payload=JSON.writeValueAsString(canonical(value));
          String encoded=JSON.writeValueAsString(List.of(event.topic,event.key,payload));
          digest=digest.add(new BigInteger(1,MessageDigest.getInstance("SHA-256").digest(encoded.getBytes(StandardCharsets.UTF_8)))).mod(MODULUS);
          count++;
          if (replay || event.topic.equals("sensor-readings") && !event.key.equals(value.get("line").asText()+"-LABELER")) continue;
          long seq=value.get("seq_no").asLong(); Instant ts=SupplyMath.time(value);
          find.setString(1,event.topic); find.setString(2,event.key); find.setLong(3,seq);
          try (ResultSet old=find.executeQuery()) {
            if (old.next()) {
              if (!old.getString(1).equals(payload)) throw new IllegalArgumentException("conflicting payload for existing producer identity");
              continue;
            }
          }
          Instant validUntil=event.topic.equals("production-plan") ? SupplyMath.shiftStart(value).plusSeconds(28800) : ts;
          if (previous != null && validUntil.isBefore(previous.minusSeconds(8*86400))) throw new IllegalArgumentException("event outside eight-day correction horizon");
          insert.setString(1,event.topic); insert.setString(2,event.key); insert.setLong(3,seq); insert.setDouble(4,epoch(ts)); insert.setString(5,payload); insert.executeUpdate();
        }
      }
      String hash=String.format("%064x",digest);
      if (replay) {
        if (!hash.equals(previousDigest) || count != previousCount) throw new IllegalArgumentException("conflicting input for previously accepted Spark batch");
      } else {
        Instant newest=asOf();
        if (newest != null) {
          prune(newest);
          try (PreparedStatement s=db.prepareStatement("INSERT OR REPLACE INTO journal_clock VALUES(1,?)")) { s.setDouble(1,epoch(newest)); s.executeUpdate(); }
        }
        try (Statement s=db.createStatement(); ResultSet r=s.executeQuery("SELECT COUNT(*) FROM events")) {
          if (r.next() && r.getLong(1)>limit) throw new IllegalArgumentException("supply journal capacity exceeded; batch rolled back");
        }
        try (PreparedStatement s=db.prepareStatement("INSERT OR REPLACE INTO last_batch VALUES(1,?,?,?)")) {
          s.setLong(1,batch); s.setString(2,hash); s.setLong(3,count); s.executeUpdate();
        }
      }
      db.commit();
    } catch (Exception e) { db.rollback(); throw e; }
    finally { db.setAutoCommit(true); }
  }
  private void prune(Instant asOf) throws Exception {
    Instant cutoff=asOf.minusSeconds(8*86400);
    List<Object[]> expired=new ArrayList<>();
    try (Statement s=db.createStatement(); ResultSet r=s.executeQuery("SELECT producer_key,seq,payload FROM events WHERE topic='production-plan'")) {
      while (r.next()) if (SupplyMath.shiftStart(SupplyMath.json(r.getString(3))).plusSeconds(28800).isBefore(cutoff)) expired.add(new Object[]{r.getString(1),r.getLong(2)});
    }
    try (PreparedStatement s=db.prepareStatement("DELETE FROM events WHERE topic='production-plan' AND producer_key=? AND seq=?")) {
      for (Object[] id : expired) { s.setString(1,(String)id[0]); s.setLong(2,(Long)id[1]); s.executeUpdate(); }
    }
    try (PreparedStatement s=db.prepareStatement("DELETE FROM events AS e WHERE e.ts<? AND e.topic!='production-plan' AND EXISTS(SELECT 1 FROM events n WHERE n.topic=e.topic AND n.producer_key=e.producer_key AND n.ts<=? AND (n.ts>e.ts OR (n.ts=e.ts AND n.seq>e.seq)))")) {
      s.setDouble(1,epoch(cutoff)); s.setDouble(2,epoch(cutoff)); s.executeUpdate();
    }
  }
  public Map<String,String> inventory() throws SQLException {
    Map<String,String> result=new TreeMap<>();
    try (Statement s=db.createStatement(); ResultSet r=s.executeQuery("SELECT e.producer_key,e.payload FROM events e WHERE e.topic='erp-inventory' AND NOT EXISTS(SELECT 1 FROM events n WHERE n.topic=e.topic AND n.producer_key=e.producer_key AND (n.ts>e.ts OR (n.ts=e.ts AND n.seq>e.seq)))")) {
      while(r.next()) result.put(r.getString(1),r.getString(2));
    }
    return result;
  }
  public Path export(Path path) throws Exception {
    Path temp=path.resolveSibling(path.getFileName()+".tmp");
    try (var out=Files.newBufferedWriter(temp,StandardCharsets.UTF_8); Statement s=db.createStatement(); ResultSet r=s.executeQuery("SELECT topic,payload FROM events WHERE topic!='erp-inventory'")) {
      while(r.next()) { out.write(JSON.writeValueAsString(List.of(r.getString(1),r.getString(2)))); out.newLine(); }
    }
    Files.move(temp,path,StandardCopyOption.REPLACE_EXISTING);
    return path.toAbsolutePath();
  }
  @Override public void close() throws SQLException { db.close(); }
}
