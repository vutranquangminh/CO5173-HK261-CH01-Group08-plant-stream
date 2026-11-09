# Dashboard SSE and Cassandra history

Version: 1.0 · Updated: 2026-11-09 · Audience: web app maintainers and project reviewers.

All four Angular dashboards (BR1–BR8) use one persistent EventSource connection for the current section and filters. Metrics and alerts arrive together. Changing section, filters or solution closes the old connection; hiding the tab closes it, and showing the tab opens a fresh stream. The Refresh button reconnects. Existing REST reads remain available for scripts and explicit queries, but Angular dashboard refresh no longer runs an HTTP polling timer.

## 1. Protocol

`GET /api/v1/dashboard/events?section=supply&solution=A&day=2026-11-09&line=L1&machine=L1-CAPPER&material=CAP&batch=BATCH-001`

Sections: `production`, `maintenance`, `quality`, `supply`. Solution: A or B. The selected plant day is required. The other parameters have the defaults shown above. Validation happens before a streaming response is opened.

The response is `text/event-stream`, `Cache-Control: no-cache, no-transform`, `X-Accel-Buffering: no`. Nginx disables buffering and caching, uses HTTP/1.1 and permits long responses. Events:

| Event | Meaning |
| --- | --- |
| `connected` | Connection accepted; includes whether Cassandra history is enabled. |
| `dashboard` | A complete `ApiResponse` containing `data.snapshot` and `data.alerts`, using the same domain DTOs as the REST APIs. |
| `heartbeat` | Keepalive, approximately every 15 seconds while reads are succeeding. |
| `stream-error` | Cassandra/dashboard read failed; last real client data stays visible with a reconnecting/error indication. The server retries on the same response. |
| `history-error` | Live data was obtained but recording its audit snapshot failed. No fabricated history is returned. |

The server sets a 3000 ms reconnect hint. Event IDs are diagnostics; **there is no Last-Event-ID replay contract**. A new connection receives a full current snapshot. Use the history endpoint for explicit historical inspection. Native EventSource handles transient network reconnects; there is no fallback HTTP polling loop.

## 2. Where updates originate

Spring MVC `SseEmitter` holds the browser response open. The existing Cassandra tables have no change notification feed, so Spring samples them every two seconds **on the server**, once per active exact selection, and shares the result among subscribers for that selection. Only changed DTOs produce `dashboard` events. This removes repeated browser requests; it is not Cassandra CDC or a transactional Spark-to-browser change stream.

The scheduler has four worker threads, with at most 64 active selections and 256 subscribers in this process. Last-client disconnect/error/timeout cancels the selection's task. Slow synchronous reads/sends can delay other selections; a multi-instance deployment would need shared admission control, a proper event bus and stronger backpressure. Poll periods and SSE delivery times are not an end-to-end latency guarantee.

BR1: OEE and line overview. BR2: machine alerts. BR3: bounded health windows and machine map. BR4: latest repair plan. BR5: defect rates, defective bottles and alerts. BR6: the exact selected batch trace (missing batch stays null). BR7: CAP/BOTTLE/LABEL inventory and shortage alerts. BR8: selected material forecast for the next three days. Solution provenance stays explicit in every pushed envelope.

## 3. Historical storage

`plant.dashboard_history` and `plant_b.dashboard_history` are Cassandra tables; **no SQLite or extra database is introduced**. Run the existing Cassandra initializer to create them. The primary key is `((section, selected_day, selection), recorded_at)`; `selection` is a length-framed encoding of normalized filter IDs. Unrelated filters are ignored in stream/history identity: a different trace batch cannot split supply/OEE history. Quality retains its exact batch, maintenance retains its machine, supply its material and production its line. Rows are newest first and expire after seven days.

Each active selection records a changed result at most once every ten seconds, using compact summaries: latest OEE/defect/health point, machine overview, up to 20 repair entries, current inventory/forecast, selected trace and bounded alerts. `recordedAt` is observation time; domain `ts`, `lastEventTs` and `writeTs` remain inside the payload. Sampling can miss intermediate states. An inactive selection is not recorded. The local observer holds subscriptions for all four sections in A and B, so its selected views continue recording while the demo is running.

`GET /api/v1/dashboard/history` accepts the same filters, plus `limit` from 1 to 500 (default 100). It returns `items: [{recordedAt,payload}]`, `enabled` and `limit` in an API envelope. Mock mode has history disabled and returns no invented stored rows. A full limit is a bounded preview, not proof that earlier history does not exist.

This audit complements existing Cassandra business time series and raw Kafka/Parquet data. It is not a lossless event archive and does not make multi-table Spark writes atomic. Retention/backup of Kafka and local Parquet files is managed separately.

## 4. Implementation references

- [Spring MVC asynchronous streaming and SSE](https://docs.spring.io/spring-framework/reference/web/webmvc/mvc-ann-async.html)
- [EventSource, named events and reconnection](https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events/Using_server-sent_events)

Validation includes real HTTP SSE tests for four sections × two solutions and data-read failure/recovery on one response, plus Angular tests for repeated pushed snapshots, mismatched provenance, reconnect state, cancellation on filter/visibility changes and absence of dashboard HTTP polling.

The quality screen accepts `?batch=<ID>` for direct links to completed traces. Padded, empty and oversized IDs fall back to the default; an explicit valid but unknown ID remains unknown and shows a missing trace.
