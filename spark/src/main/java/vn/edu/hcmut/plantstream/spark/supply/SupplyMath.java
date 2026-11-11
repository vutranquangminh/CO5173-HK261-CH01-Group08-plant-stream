package vn.edu.hcmut.plantstream.spark.supply;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.Serializable;
import java.time.*;
import java.util.*;

/** BR7/BR8 event-time calculations. Unknown coverage stays null, including after corrections. */
public final class SupplyMath {
  public static final ZoneId ZONE = ZoneId.of("Asia/Ho_Chi_Minh");
  private static final ObjectMapper JSON = new ObjectMapper();
  private SupplyMath() {}

  public static JsonNode json(String value) {
    try { return JSON.readTree(value); }
    catch (Exception e) { throw new IllegalArgumentException("invalid supply JSON", e); }
  }
  public static Instant time(JsonNode value) { return OffsetDateTime.parse(value.get("ts").asText()).toInstant(); }
  private static boolean newer(JsonNode a, JsonNode b) {
    int order = time(a).compareTo(time(b));
    return order > 0 || order == 0 && a.get("seq_no").asLong() > b.get("seq_no").asLong();
  }
  public static Map<String, JsonNode> latest(List<JsonNode> values, java.util.function.Function<JsonNode, String> key) {
    Map<String, JsonNode> result = new TreeMap<>();
    for (JsonNode value : values) result.merge(key.apply(value), value, (a, b) -> newer(b, a) ? b : a);
    return result;
  }
  public static void validateBom(JsonNode bom) {
    if (!bom.isObject() || bom.isEmpty()) throw new IllegalArgumentException("BOM must contain products");
    Map<String, String> units = new HashMap<>();
    bom.fields().forEachRemaining(product -> {
      if (product.getKey().isBlank() || !product.getValue().isObject() || product.getValue().isEmpty())
        throw new IllegalArgumentException("empty BOM product");
      product.getValue().fields().forEachRemaining(material -> {
        JsonNode entry = material.getValue();
        double quantity = entry.path("qty_per_bottle").asDouble(Double.NaN);
        String unit = entry.path("unit").asText("");
        if (!entry.path("qty_per_bottle").isNumber() || !Double.isFinite(quantity) || quantity <= 0 || unit.isBlank())
          throw new IllegalArgumentException("positive BOM quantities and units required");
        String old = units.putIfAbsent(material.getKey(), unit);
        if (old != null && !old.equals(unit)) throw new IllegalArgumentException("inconsistent material units");
      });
    });
  }
  private static String planKey(JsonNode p) { return p.get("shift_date").asText()+"/"+p.get("shift").asText()+"/"+p.get("line").asText(); }
  public static Map<String, JsonNode> plans(List<JsonNode> plans, Instant asOf) {
    return latest(plans.stream().filter(p -> !time(p).isAfter(asOf)).toList(), SupplyMath::planKey);
  }
  public static Instant shiftStart(JsonNode p) {
    int hour = "ABC".indexOf(p.get("shift").asText()) * 8;
    if (hour < 0) throw new IllegalArgumentException("invalid shift");
    return LocalDate.parse(p.get("shift_date").asText()).atTime(hour, 0).atZone(ZONE).toInstant();
  }
  private static double seconds(Instant a, Instant b) { return Duration.between(a, b).toNanos()/1e9; }
  private static Instant min(Instant a, Instant b) { return a.isBefore(b) ? a : b; }
  private static Instant max(Instant a, Instant b) { return a.isAfter(b) ? a : b; }
  private static void addProduct(Map<String, Double> amounts, JsonNode bom, String product, double bottles) {
    JsonNode materials = bom.get(product);
    if (materials == null) throw new IllegalArgumentException("product absent from BOM: " + product);
    materials.fields().forEachRemaining(e -> amounts.merge(e.getKey(), bottles*e.getValue().get("qty_per_bottle").asDouble(), Double::sum));
  }
  public static Map<String, Double> demand(List<JsonNode> input, JsonNode bom, Instant asOf) {
    Map<String, Double> result = new TreeMap<>();
    for (JsonNode p : plans(input, asOf).values()) {
      Instant start = shiftStart(p), end = start.plusSeconds(28800);
      double overlap = Math.max(0, seconds(max(start, asOf), min(end, asOf.plusSeconds(28800))));
      if (overlap > 0) addProduct(result, bom, p.get("product").asText(), p.get("target_bottles").asDouble()*overlap/28800);
    }
    return result;
  }
  public record Segment(String line, Instant start, Instant end, double bottles, boolean reset) implements Serializable {}
  public static List<Segment> segments(List<JsonNode> sensors) {
    Map<String, JsonNode> identities = latest(sensors, s -> s.get("machine_id").asText()+"/"+s.get("seq_no").asText());
    Map<String, JsonNode> points = latest(new ArrayList<>(identities.values()), s -> s.get("machine_id").asText()+"/"+time(s));
    Map<String, List<JsonNode>> byLine = new TreeMap<>();
    for (JsonNode s : points.values()) {
      String line = s.get("line").asText();
      if (s.get("machine_id").asText().equals(line+"-LABELER")) byLine.computeIfAbsent(line, k -> new ArrayList<>()).add(s);
    }
    List<Segment> result = new ArrayList<>();
    for (var entry : byLine.entrySet()) {
      List<JsonNode> values = entry.getValue();
      values.sort(Comparator.comparing(SupplyMath::time).thenComparingLong(s -> s.get("seq_no").asLong()));
      for (int i = 1; i < values.size(); i++) {
        JsonNode a = values.get(i-1), b = values.get(i);
        double old = a.get("bottle_count").asDouble(), next = b.get("bottle_count").asDouble();
        if (old < 0 || next < 0) throw new IllegalArgumentException("negative counter");
        result.add(new Segment(entry.getKey(), time(a), time(b), next >= old ? next-old : next, next < old));
      }
    }
    return result;
  }
  private static String keyAt(Instant instant, String line) {
    ZonedDateTime point = instant.atZone(ZONE);
    return point.toLocalDate()+"/"+"ABC".charAt(point.getHour()/8)+"/"+line;
  }
  public static Map<String, Double> consumption(List<Segment> segments, List<JsonNode> input, JsonNode bom,
      Instant start, Instant end, Instant knowledge, double tolerance) {
    Map<String, JsonNode> plans = plans(input, knowledge);
    Set<String> active = new HashSet<>();
    if (end.isAfter(start)) {
      for (JsonNode p : plans.values()) if (p.get("target_bottles").asDouble() > 0
          && shiftStart(p).isBefore(end) && shiftStart(p).plusSeconds(28800).isAfter(start)) active.add(p.get("line").asText());
      for (String line : active) {
        List<Segment> observed = segments.stream().filter(s -> s.line.equals(line)).toList();
        if (observed.isEmpty() || observed.stream().map(Segment::start).min(Comparator.naturalOrder()).orElseThrow().isAfter(start)
            || observed.stream().map(Segment::end).max(Comparator.naturalOrder()).orElseThrow().isBefore(end)) return null;
      }
    }
    Map<String, Double> amounts = new TreeMap<>();
    for (Segment s : segments) {
      if (!s.end.isAfter(start) || !s.start.isBefore(end)) continue;
      Instant first = max(start, s.start), last = min(end, s.end);
      double bottles = s.bottles;
      boolean clipped = first.isAfter(s.start) || last.isBefore(s.end);
      if (clipped) {
        if (s.reset || seconds(s.start, s.end) > tolerance) return null;
        bottles *= seconds(first, last)/seconds(s.start, s.end);
      }
      if (bottles == 0) continue;
      Instant attributedEnd = last.minusNanos(1);
      String day = attributedEnd.atZone(ZONE).toLocalDate().toString();
      Set<String> products = new HashSet<>();
      for (JsonNode p : plans.values()) if (p.get("shift_date").asText().equals(day) && p.get("line").asText().equals(s.line)) products.add(p.get("product").asText());
      String product;
      if (products.size() == 1) product = products.iterator().next();
      else {
        JsonNode matching = plans.get(keyAt(attributedEnd, s.line));
        if (matching == null || first.isBefore(shiftStart(matching))) return null;
        product = matching.get("product").asText();
      }
      if (clipped) for (Instant point : List.of(s.start, s.end.minusNanos(1))) {
        JsonNode matching = plans.get(keyAt(point, s.line));
        if (matching == null || !matching.get("product").asText().equals(product)) return null;
      }
      addProduct(amounts, bom, product, bottles);
    }
    return amounts;
  }
  public static Map<String, Map<LocalDate, Double>> history(List<JsonNode> sensors, List<JsonNode> plans, JsonNode bom, Instant asOf) {
    List<JsonNode> visible = sensors.stream().filter(s -> !time(s).isAfter(asOf) && s.get("machine_id").asText().equals(s.get("line").asText()+"-LABELER")).toList();
    List<Segment> segments = segments(visible);
    Set<String> lines = new HashSet<>(), materials = new TreeSet<>();
    plans.stream().filter(p -> !time(p).isAfter(asOf)).forEach(p -> lines.add(p.get("line").asText()));
    bom.elements().forEachRemaining(p -> p.fieldNames().forEachRemaining(materials::add));
    Map<String, Map<LocalDate, Double>> result = new TreeMap<>();
    materials.forEach(m -> result.put(m, new TreeMap<>()));
    for (int ago = 7; ago > 0; ago--) {
      LocalDate day = asOf.atZone(ZONE).toLocalDate().minusDays(ago);
      Instant start = day.atStartOfDay(ZONE).toInstant(), end = start.plusSeconds(86400);
      boolean complete = !lines.isEmpty();
      for (String line : lines) {
        List<Instant> points = visible.stream().filter(s -> s.get("line").asText().equals(line)).map(SupplyMath::time).toList();
        if (points.isEmpty() || points.stream().min(Comparator.naturalOrder()).orElseThrow().isAfter(start)
            || points.stream().max(Comparator.naturalOrder()).orElseThrow().isBefore(end)) complete = false;
      }
      Map<String, Double> usage = complete ? consumption(segments, plans, bom, start, end, asOf, 2) : null;
      for (String material : materials) result.get(material).put(day, usage == null ? null : usage.getOrDefault(material, 0.0));
    }
    return result;
  }
  public static LocalDate reorder(Double stock, Double mean, double reserve, int lead, LocalDate today) {
    if (stock == null || mean == null) return null;
    if (stock <= reserve) return today;
    if (mean == 0) return null;
    return today.plusDays(Math.max(0, (long)Math.floor((stock-reserve)/mean-lead)));
  }
  public record Part(Map<String, Double> demand, Map<String, Double> recent,
      Map<String, Map<String, Double>> usage, Map<String, Map<LocalDate, Double>> history) implements Serializable {}
  public static Part line(Iterable<String> encoded, Map<String, String> snapshots, String bomText, Instant asOf, boolean forecast) {
    List<JsonNode> plans = new ArrayList<>(), sensors = new ArrayList<>();
    for (String text : encoded) {
      JsonNode envelope = json(text), value = json(envelope.get(1).asText());
      (envelope.get(0).asText().equals("production-plan") ? plans : sensors).add(value);
    }
    JsonNode bom = json(bomText);
    List<Segment> segments = segments(sensors);
    Map<String, Map<String, Double>> usage = new TreeMap<>();
    snapshots.forEach((m, s) -> usage.put(m, consumption(segments, plans, bom, time(json(s)), asOf, asOf, 0)));
    return new Part(demand(plans, bom, asOf), consumption(segments, plans, bom, asOf.minusSeconds(60), asOf, asOf, 0),
        usage, forecast ? history(sensors, plans, bom, asOf) : Map.of());
  }
  private static Map<String, Double> sum(List<Map<String, Double>> values) {
    if (values.stream().anyMatch(Objects::isNull)) return null;
    Map<String, Double> result = new TreeMap<>();
    values.forEach(v -> v.forEach((m, q) -> result.merge(m, q, Double::sum)));
    return result;
  }
  public record Output(List<Map<String, Object>> inventory, List<Map<String, Object>> alerts,
      List<Map<String, Object>> forecast) implements Serializable {}
  private static Map<String, Object> row(Object... entries) {
    Map<String, Object> result = new LinkedHashMap<>();
    for (int i=0; i<entries.length; i+=2) result.put((String)entries[i], entries[i+1]);
    return result;
  }
  public static Output combine(List<Part> parts, Map<String, String> snapshots, Instant asOf, boolean forecast) {
    Map<String, Double> demand = sum(parts.stream().map(Part::demand).toList());
    Map<String, Double> recent = sum(parts.stream().map(Part::recent).toList());
    List<Map<String, Object>> inventory = new ArrayList<>(), alerts = new ArrayList<>(), forecasts = new ArrayList<>();
    LocalDate today = asOf.atZone(ZONE).toLocalDate();
    for (var entry : new TreeMap<>(snapshots).entrySet()) {
      String material = entry.getKey();
      JsonNode snapshot = json(entry.getValue());
      Map<String, Double> used = sum(parts.stream().map(p -> p.usage.get(material)).toList());
      Double stock = used == null || time(snapshot).isBefore(asOf.minusSeconds(8*86400)) ? null
          : Math.max(0, snapshot.get("qty_on_hand").asDouble()-used.getOrDefault(material, 0.0));
      double required = demand.getOrDefault(material, 0.0), reserve = snapshot.get("reorder_point").asDouble();
      int lead = snapshot.get("lead_time_days").asInt();
      inventory.add(row("material", material, "qty_on_hand", stock, "consumed_last_min", recent == null ? null : recent.getOrDefault(material, 0.0),
          "demand_next_8h", required, "hours_left", stock == null || required == 0 ? null : stock/(required/8),
          "reorder_point", reserve, "lead_time_days", lead, "last_event_ts", asOf));
      if (stock != null) {
        double shortage = Math.max(0, required-stock);
        alerts.add(row("target", material, "day", today, "ts", asOf, "kind", "MATERIAL_SHORTAGE", "br", "BR7",
            "severity", shortage > 0 ? "CRITICAL" : "INFO", "message", String.format(Locale.ROOT, "%s: shortage %g; stock %g; planned 8h demand %g", material, shortage, stock, required), "value", shortage, "threshold", 0.0));
      }
      if (forecast) {
        Double total = parts.isEmpty() ? null : 0.0;
        for (Part part : parts) for (int ago=7; ago>0; ago--) {
          Double value = part.history.getOrDefault(material, Map.of()).get(today.minusDays(ago));
          total = total == null || value == null ? null : total+value;
        }
        Double mean = total == null ? null : total/7;
        LocalDate reorder = reorder(stock, mean, reserve, lead, today);
        for (int ahead=1; ahead<=3; ahead++) forecasts.add(row("material", material, "forecast_date", today.plusDays(ahead),
            "forecast_qty", mean, "ma7_daily", mean, "qty_on_hand", stock, "reorder_date", reorder, "lead_time_days", lead, "generated_ts", asOf));
      }
    }
    return new Output(inventory, alerts, forecasts);
  }
}
