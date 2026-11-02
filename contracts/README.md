# contracts

The five Kafka topics are the contract between members. Owner: Trịnh Hoàng Anh (issue #4).

```
contracts/
  schemas/<topic>.schema.json   JSON Schema of one record
  samples/<topic>.jsonl         about 1000 sample records, one JSON object per line
```

Rules:
- Every record has `ts` (event time, ISO-8601 with offset) and `seq_no` (increasing per producer).
- A schema change goes through a PR labelled `area: contract`, updates `spark/src/main/java/vn/edu/hcmut/plantstream/spark/Schemas.java` in the same PR,
  and is announced to the team.
