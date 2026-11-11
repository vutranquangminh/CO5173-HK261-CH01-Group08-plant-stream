package vn.edu.hcmut.plantstream.spark.supply;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SupplyJournalTest {
  static final Instant NOW=OffsetDateTime.parse("2026-11-08T00:00:00+07:00").toInstant();
  static SupplyJournal.Event stock(Instant ts,long seq,int qty) {
    return new SupplyJournal.Event("erp-inventory","CAP","{\"ts\":\""+ts+"\",\"seq_no\":"+seq+",\"material\":\"CAP\",\"qty_on_hand\":"+qty+",\"qty_received\":0,\"reorder_point\":2000,\"lead_time_days\":2}");
  }
  static SupplyJournal.Event plan(Instant ts,long seq,LocalDate day) {
    return new SupplyJournal.Event("production-plan","L1","{\"ts\":\""+ts+"\",\"seq_no\":"+seq+",\"line\":\"L1\",\"shift_date\":\""+day+"\",\"shift\":\"A\",\"product\":\"WATER_500ML\",\"target_bottles\":12000}");
  }
  @Test void givenSinkFailureWhenSameBatchRetriesAfterRestartThenStateDoesNotDoubleCount(@TempDir Path root) throws Exception {
    var input=List.of(stock(NOW,1,10000),stock(NOW.minusSeconds(10),2,9000));
    try (var journal=new SupplyJournal(root.resolve("state.sqlite"),100)) { journal.ingest(input.iterator(),0); }
    try (var journal=new SupplyJournal(root.resolve("state.sqlite"),100)) {
      journal.ingest(List.of(input.get(1),input.get(0)).iterator(),0);
      assertEquals(10000,SupplyMath.json(journal.inventory().get("CAP")).get("qty_on_hand").asInt());
      assertThrows(IllegalArgumentException.class,()->journal.ingest(List.of(stock(NOW,1,15000)).iterator(),0));
      assertEquals(NOW,journal.asOf());
    }
  }
  @Test void givenIdentityConflictWhenBatchFailsThenEntireBatchRollsBack(@TempDir Path root) throws Exception {
    try(var journal=new SupplyJournal(root.resolve("state.sqlite"),100)) {
      journal.ingest(List.of(stock(NOW,1,10000)).iterator(),0);
      assertThrows(IllegalArgumentException.class,()->journal.ingest(List.of(stock(NOW.plusSeconds(1),2,9999),stock(NOW,1,5)).iterator(),1));
      assertEquals(NOW,journal.asOf());
      assertEquals(10000,SupplyMath.json(journal.inventory().get("CAP")).get("qty_on_hand").asInt());
    }
  }
  @Test void givenExpiredCapacityWhenFutureBatchArrivesThenCompactBeforeEnforcingLimit(@TempDir Path root) throws Exception {
    try(var journal=new SupplyJournal(root.resolve("state.sqlite"),2)) {
      journal.ingest(List.of(stock(NOW.minusSeconds(20*86400),1,10000),stock(NOW.minusSeconds(19*86400),2,9000)).iterator(),0);
      var next=List.of(stock(NOW,3,8000)); journal.ingest(next.iterator(),1);
      journal.ingest(next.iterator(),1);
      assertEquals(NOW,journal.asOf());
    }
  }
  @Test void givenUnexpiredCapacityWhenBatchOverflowsThenReceiptAndClockRollBack(@TempDir Path root) throws Exception {
    try(var journal=new SupplyJournal(root.resolve("state.sqlite"),1)) {
      journal.ingest(List.of(stock(NOW,1,10000)).iterator(),0);
      assertThrows(IllegalArgumentException.class,()->journal.ingest(List.of(stock(NOW.plusSeconds(1),2,9999)).iterator(),1));
      assertEquals(NOW,journal.asOf());
    }
  }
  @Test void givenOldPublicationWhenCompactingThenFuturePlansRemainAndClockNeverRewinds(@TempDir Path root) throws Exception {
    LocalDate tomorrow=NOW.atZone(SupplyMath.ZONE).toLocalDate().plusDays(1);
    try(var journal=new SupplyJournal(root.resolve("state.sqlite"),10)) {
      journal.ingest(List.of(plan(NOW.minusSeconds(20*86400),1,tomorrow),stock(NOW,1,10000)).iterator(),0);
      String history=Files.readString(journal.export(root.resolve("history.jsonl")));
      assertTrue(history.contains(tomorrow.toString()));
      journal.ingest(List.of(plan(NOW.plusSeconds(2*86400),2,tomorrow.minusDays(9))).iterator(),1);
      assertEquals(NOW.plusSeconds(2*86400),journal.asOf());
    }
  }
  @Test void givenInvalidKafkaKeyWhenIngestingThenNoStateIsCommitted(@TempDir Path root) throws Exception {
    var valid=stock(NOW,1,10000);
    try(var journal=new SupplyJournal(root.resolve("state.sqlite"),10)) {
      assertThrows(IllegalArgumentException.class,()->journal.ingest(List.of(new SupplyJournal.Event(valid.topic(),"LABEL",valid.value())).iterator(),0));
      assertNull(journal.asOf());
    }
  }
}
