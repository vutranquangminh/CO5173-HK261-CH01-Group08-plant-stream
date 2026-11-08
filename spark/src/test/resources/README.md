# Supply migration vectors

`supply-python-parity.json` captures 30 cases from the BR7/BR8 Python
implementation at commit `68f542c`, before converting it to Java. Expected
inventory, alerts and forecasts were generated with `inventory_rows` and
`forecast_rows`; timestamps are normalized to UTC. `SupplyMathTest` compares the
Java results with these captured values, allowing equivalent timestamp and
numeric representations and excluding presentation-only alert wording.

Cases cover snapshots/receipts, plan replacement and cancellation, multiple
lines, duplicate and corrected counter points, resets, ambiguous coverage,
complete and missing forecast days, late product corrections and reorder dates.
`SupplyJournalTest` separately checks durable replay/rollback/compaction;
`SupplyRegression` checks distributed calculation and actual Cassandra updates.
