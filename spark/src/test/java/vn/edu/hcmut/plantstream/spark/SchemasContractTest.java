package vn.edu.hcmut.plantstream.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** {@link Schemas} must have exactly the fields of {@code contracts/schemas/<topic>.schema.json}. */
class SchemasContractTest {
  /** Maven runs the tests in the module directory. */
  private static final Path SCHEMAS = Path.of("..", "contracts", "schemas");

  @Test
  void sparkSchemasMatchTheContract() throws IOException {
    ObjectMapper json = new ObjectMapper();
    for (Map.Entry<String, StructType> topic : Schemas.TOPICS.entrySet()) {
      JsonNode schema = json.readTree(SCHEMAS.resolve(topic.getKey() + ".schema.json").toFile());
      Set<String> contract = new TreeSet<>();
      schema.get("properties").fieldNames().forEachRemaining(contract::add);
      Set<String> spark = new TreeSet<>(Arrays.asList(topic.getValue().fieldNames()));
      assertEquals(contract, spark, topic.getKey());
    }
  }
}
