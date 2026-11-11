package vn.edu.hcmut.plantstream.spark;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
class StartingOffsetsTest {
  @Test void narrowsMultiTopicManifestToTheSourceSubscription() {
    String all="{\"sensor-readings\":{\"0\":7},\"qc-results\":{\"0\":9},\"mes-batches\":{\"0\":2}}";
    assertEquals("{\"qc-results\":{\"0\":9}}",Streams.startingOffsets(all,"qc-results"));
    assertEquals("{\"sensor-readings\":{\"0\":7},\"mes-batches\":{\"0\":2}}",Streams.startingOffsets(all,"sensor-readings","mes-batches"));
    assertThrows(IllegalArgumentException.class,()->Streams.startingOffsets(all,"erp-inventory"));
    assertThrows(IllegalArgumentException.class,()->Streams.startingOffsets("invalid","qc-results"));
    assertEquals("earliest",Streams.startingOffsets("earliest","qc-results"));
  }
}
