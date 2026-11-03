# contracts

The five Kafka topics are the contract between members. Owner: Trịnh Hoàng Anh (issue #4).

```
contracts/
  schemas/<topic>.schema.json   JSON Schema (draft 2020-12) of one record
  samples/<topic>.jsonl         sample records, one JSON object per line (make samples)
```

## 1. Topics

| Topic | Key | Partitions | Producer | Rate in the demo plant (3 lines) |
|---|---|---|---|---|
| `sensor-readings` | `machine_id` | 12 | simulator core (#3) | 12 records/s, one per machine |
| `qc-results` | `line` | 3 | qc generator (#15) | one per bottle, about 28/s |
| `mes-batches` | `batch_id` | 3 | mes generator (#15) | 2 per batch (start and end) |
| `erp-inventory` | `material` | 1 | supply generator (#24) | one snapshot per material every few minutes |
| `production-plan` | `line` | 1 | supply generator (#24) | one per line and shift, published ahead |

Kafka orders records per partition, so the key decides what stays in order: every reading of one machine,
every inspection of one line, both events of one batch.

## 2. Rules for Every Record

- `ts` is the event time, written by the simulator core: ISO-8601 with milliseconds and the plant offset,
  `2026-11-02T08:15:03.000+07:00`. Spark parses it as a timestamp; the plant time zone is `Asia/Ho_Chi_Minh`.
- `seq_no` is 1, 2, 3, ... per topic and Kafka key, continued across simulator restarts. A gap is a lost record,
  a repeat is a duplicate; the correctness check (#7) counts both.
- No other field is allowed (`additionalProperties: false`); a new field is a contract change.

## 3. Shared Values

| Field | Values |
|---|---|
| `line` | `L1`, `L2`, `L3` (`L1`..`L30` in throughput runs) |
| `machine_id` | `<line>-MIXER`, `-FILLER`, `-CAPPER`, `-LABELER`, in flow order |
| `state` | `RUN`, `STOP` |
| `bottle_count` | Cumulative per machine, never decreases; bottles in a period are differences of it |
| `result` | `OK` or a defect code: `CAP`, `LABEL`, `FILL` |
| `batch_id` | `<line>-<batch start, yyyyMMdd'T'HHmmss plant time>`, e.g. `L1-20261102T080000` |
| `material` | `BOTTLE`, `CAP`, `LABEL`; bill of materials of `WATER_500ML` is 1 of each per bottle |
| `shift` | `A` 00-08, `B` 08-16, `C` 16-24 plant time; `shift_date` is `yyyy-MM-dd` |
| `end_ts` | Null on the start event of a batch |

Units: vibration mm/s, temp degrees Celsius, pressure bar, current A, quantities in pieces.

## 4. Samples

`make samples` simulates one day from 2026-11-02 00:00 and keeps at most 1000 records per topic
(`production-plan` has 63: 7 days x 3 shifts x 3 lines). The output is the same on every run.
`sensor-readings` comes from the real generator; the other four topics come from example generators in
`simulator/src/main/java/vn/edu/hcmut/plantstream/simulator/contract/` until #15 and #24 register theirs. Switch
`ContractSamples` to them and run `make samples` again in that PR.

## 5. Changing the Contract

A schema change goes through a PR labelled `area: contract` that updates, in the same PR:

1. `contracts/schemas/<topic>.schema.json` and, with `make samples`, `contracts/samples/`;
2. `spark/src/main/java/vn/edu/hcmut/plantstream/spark/Schemas.java`;
3. the generator that writes the field.

`ContractTest` (simulator) validates the samples and the output of every registered generator against the
schemas; `SchemasContractTest` (spark) checks that `Schemas.java` has exactly the schema fields. Announce the
change to the team.
