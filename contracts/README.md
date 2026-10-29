# contracts

The five Kafka topics are the contract between members. Owner: TV1 (issue #4).

```
contracts/
  schemas/<topic>.schema.json   JSON Schema of one record
  samples/<topic>.jsonl         about 1000 sample records, one JSON object per line
```

Rules:
- Every record has `ts` (event time, ISO-8601 with offset) and `seq_no` (increasing per producer).
- A schema change goes through a PR labelled `area: contract`, updates `spark/common/schemas.py` in the same PR,
  and is announced to the team.
