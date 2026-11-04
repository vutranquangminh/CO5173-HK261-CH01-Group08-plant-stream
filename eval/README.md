# eval

Evaluation of solutions A and B on the three criteria. Plan first, then measure (issue #32).
The definitions, methods and proposed targets are in `docs/reference/04-evaluation-plan.md`.
Team approval of the targets on the #32 PR is required before collecting measurements.

| Script | Criterion | Owner | Issue |
|---|---|---|---|
| Correctness checker (seq_no vs Cassandra, restart test, offline OEE) | Data correctness | Trịnh Hoàng Anh | #7 |
| Latency p50/p95, throughput, CPU/RAM | Performance | @banhca02 | #19 |
| A vs B experiment runner and results table | All three | @banhca02 | #20 |

Write results to `eval/results/` (CSV and charts) so the report cites reproducible numbers.
