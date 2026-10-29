# API Contract — Plant Stream

**Document version:** 0.2 (API được triển khai trong app/backend, issue #22)

**Last updated:** 2026-10-29

**Audience:** Thiên, người viết Spark BR1–BR8, backend/frontend và reviewer.

**Issue / task:** #22 / APP-01–APP-06. REST implementation có mock/API tests và Cassandra integration tests. Fixtures không chứng minh Spark jobs của nhóm đã hoàn thành.

## 1. Nguồn dữ liệu và trách nhiệm

- Schema hiện có: [tables.cql](../cassandra/tables.cql), [keyspaces.cql](../cassandra/keyspaces.cql).
- Quy tắc partition/day: [Cassandra data model](reference/02-cassandra-data-model.md).
- Event fields: [schemas.py](../spark/common/schemas.py); Kafka schema không thay thế schema của bảng kết quả.
- [app/README.md](../app/README.md) còn mô tả Streamlit. Spring API là đề xuất theo issue #22; Angular thuộc quyết định UI-01.
- Backend đọc kết quả Spark từ Cassandra, validate request, map DTO; không tính lại OEE, health, shortage hoặc forecast, không ghi Cassandra.
- Endpoint, tên DTO và giới hạn dưới đây được triển khai trong `app/backend/`. CQL/table/column là hiện trạng đã đọc trực tiếp; API không tự thay schema.
- Examples là mock fixtures minh họa contract, không phải kết quả đo hoặc dữ liệu sản xuất. Không chuyển sang mock khi nguồn thật gặp lỗi.

## 2. Quy ước chung

Base path `/api/v1`. Chỉ GET trong phạm vi này.

| Tham số / dữ liệu | Quy ước đề xuất |
|---|---|
| `solution` | Optional, mặc định `A`; chỉ `A` → `plant`, `B` → `plant_b`. Không nhận tên keyspace tự do |
| `day` | Required ở time-series và repair plan; `YYYY-MM-DD`, ngày nhà máy `Asia/Ho_Chi_Minh` |
| `from`, `to` | Optional ở time-series, phải đi cùng nhau; ISO 8601 có offset; đầu ngày <= from < to <= đầu ngày kế tiếp theo giờ nhà máy |
| Lịch sử qua nửa đêm | UI chia thành tối đa hai request ngày liên tiếp, cùng solution/entity, ghép theo timestamp; không mặc định dùng ngày UTC |
| `limit` | Time-series/alerts/bottles: mặc định 60, từ 1 đến 500; không có tổng số dòng hoặc page number |
| Forecast dates | `fromDate`, `toDate` bắt buộc, inclusive, tối đa 3 ngày lịch liên tiếp |
| IDs | Chuỗi không rỗng, không whitespace đầu/cuối, tối đa 128 ký tự; không nội suy vào CQL |
| Line/machine | Danh mục cấu hình: L1–L3 và `L{1..3}-{MIXER,FILLER,CAPPER,LABELER}` theo simulator README |
| Material/product | Danh mục sẽ chốt GEN-02; ví dụ CAP chỉ là fixture. Chưa tự gán BOM hoặc đơn vị thật |
| Timestamp response | ISO 8601 UTC với `Z`; date giữ `YYYY-MM-DD` |
| Tên field | DTO camelCase; mapping trực tiếp snake_case CQL. Không trả entity hoặc Kafka metadata |
| Numeric | JSON number; OEE/availability/performance/quality/defectRate là 0..1; health 0..100. Không đổi NULL thành 0 |
| Thứ tự | Series/alerts/bottles mới nhất trước theo clustering; chart tự sắp lại để vẽ. Forecast tăng theo ngày; repair plan tăng theo rank |
| Cache/polling | Cache key gồm solution, endpoint, entity, day/range/limit. Poll alerts 2s khi trang active, hủy request/timer cũ khi đổi filter/solution |

Response thành công dùng chung envelope:

```json
{
  "code": "SUCCESS",
  "message": "OK",
  "data": {"items": []},
  "meta": {"solution": "A", "source": "cassandra", "plantTimezone": "Asia/Ho_Chi_Minh"},
  "timestamp": "2026-10-29T03:02:00Z"
}
```

`source` là `cassandra` hoặc `mock` (profile được chọn tường minh). `timestamp` là thời điểm tạo HTTP response, không chứng minh dữ liệu Spark mới. Giữ `writeTs`/`lastEventTs` khi bảng có chúng; không bịa `lastEventTs` cho bảng thiếu cột này. Chưa có ngưỡng stale thống nhất, không kết luận connected/fresh chỉ vì HTTP 200.

Mỗi collection dùng `data.items`. Series/alerts/bottles thêm `data.hasMore`: đọc tối đa `limit + 1`, trả tối đa `limit` và báo còn dữ liệu trong khoảng đã chọn. Đây là API lấy các dòng mới nhất, chưa hỗ trợ cursor. `hasMore=true` không có nghĩa UI đã nhận đủ toàn bộ lịch sử. Tiebreak giữ đúng clustering key.

## 3. Endpoints và query patterns

Mọi endpoint hỗ trợ `solution`. Các trường required dưới đây thiếu/sai trả 400. Query thực dùng bind parameters; tên bảng/keyspace lấy từ code/allowlist, không từ input tùy ý. Không dùng `ALLOW FILTERING` hoặc quét toàn bảng để sửa thiếu partition key.

| BR | Endpoint GET | Required inputs | Bảng và truy vấn |
|---|---|---|---|
| BR1 | `/production/lines/{line}/oee` | line, day | `oee_by_line WHERE line=? AND day=?`, optional minute_ts range, LIMIT limit+1 |
| BR2 | `/production/alerts` | target, day | `alerts WHERE target=? AND day=?`, optional ts range, LIMIT limit+1 |
| BR3 | `/maintenance/machines/{machineId}/health` | machineId, day | `machine_health WHERE machine_id=? AND day=?`, optional ts range, LIMIT limit+1 |
| BR4 | `/maintenance/repair-plans` | day | Latest plan: query plan_ts of newest row for day, then query exact `(day,plan_ts)`; optional planTs selects exact version |
| BR5 | `/quality/defect-rates` | line, day | `defect_rate WHERE line=? AND day=?`, optional minute_ts range, LIMIT limit+1 |
| BR5 | `/quality/defective-bottles` | line, day | `defective_bottles WHERE line=? AND day=?`, optional ts range, LIMIT limit+1 |
| BR5 | `/quality/alerts` | target, day | Shared alerts query, same partition/range/limit as Production |
| BR6 | `/quality/batches/{batchId}/trace` | batchId | `batch_trace WHERE batch_id=?` |
| BR7 | `/supply/inventory` | materials, 1–20 unique IDs | Point reads `inventory_now WHERE material=?` per material; preserve request order |
| BR7 | `/supply/alerts` | target, day | Shared alerts query, same partition/range/limit as Production |
| BR8 | `/supply/forecast` | material, fromDate, toDate | `material_forecast WHERE material=? AND forecast_date>=? AND forecast_date<=?` |

Alerts return **all kinds stored for the requested target**, including `br`/`kind`; the route is a UI grouping, not a server filter on a non-key column. There is no global factory alert feed or server-side kind/br filter in v0.1. The UI chooses known target IDs, fetches bounded partitions and labels any client-filtered subset; it must not claim a complete feed when hasMore=true. Target names must remain unique across line/machine/material domains; BR owners must confirm this before producers publish alerts.

Repair plan returns `data.day`, `data.planTs`, `data.items`, `data.hasMore`. No rows → planTs=null, empty items. Do not use `LIMIT 12` over the whole day and mix ranks from different plan versions. Bound one version to 500 rows (+1 to detect truncation). Cassandra reads/writes are not an atomic plan snapshot: a partially published newest plan may be visible; a complete-plan marker would require a separately reviewed schema/producer change.

Inventory has no unbounded list endpoint. Repeated `materials=CAP&materials=BOTTLE` selects explicit materials; duplicate/empty/>20 IDs → 400. Missing IDs go in `data.missingMaterials`; no row is synthesized with zero stock. A UI catalogue must come from agreed configuration, not a full scan of inventory_now. Metadata catalogue endpoints are deferred to APP-06 if needed.

Forecast missing dates go in `data.missingDates` (only the requested <=3 days). Missing forecast does not mean zero consumption. Plan/trace/forecast do not invent history beyond the data actually stored.

## 4. DTOs và JSON mẫu cho tám BR

These JSON blocks are the **data field** of the shared envelope. Each item is a projected row DTO; fields not projected are not calculated by the API. Timestamps below illustrate 10:00 in the plant (03:00Z).

### 4.1. BR1 — OEE

`GET /api/v1/production/lines/L1/oee?day=2026-10-29&solution=A&limit=60`

```json
{"items":[{"line":"L1","day":"2026-10-29","minuteTs":"2026-10-29T03:00:00Z","availability":0.9,"performance":0.95,"quality":0.99,"oee":0.84645,"lastEventTs":"2026-10-29T03:00:59Z","writeTs":"2026-10-29T03:01:02Z"}],"hasMore":false}
```

DTO source: `line`, `day`, `minute_ts`, `availability`, `performance`, `quality`, `oee`, `last_event_ts`, `write_ts`. Spark supplies all metrics; frontend formats 0.84645 as a percentage. Cross-line overview uses three bounded reads.

### 4.2. BR2 — Machine stop alert

`GET /api/v1/production/alerts?target=L1-CAPPER&day=2026-10-29`

```json
{"items":[{"target":"L1-CAPPER","day":"2026-10-29","ts":"2026-10-29T03:00:00Z","kind":"MACHINE_STOP","br":"BR2","severity":"WARN","message":"Machine stopped","value":null,"threshold":null,"writeTs":"2026-10-29T03:00:05Z"}],"hasMore":false}
```

Alert DTO source: `target`, `day`, `ts`, `kind`, `br`, `severity`, `message`, `value`, `threshold`, `write_ts`. The numeric meaning/unit of value/threshold is owned by each BR and must be documented before display; no guessed unit. The API does not infer whether an old alert is resolved: there is no resolution field in the current table.

### 4.3. BR3 — Machine health

`GET /api/v1/maintenance/machines/L1-CAPPER/health?day=2026-10-29`

```json
{"items":[{"machineId":"L1-CAPPER","line":"L1","day":"2026-10-29","ts":"2026-10-29T03:00:00Z","health":72.0,"zVibration":1.2,"zTemp":0.3,"zCurrent":0.5,"zMax":1.2,"lastEventTs":"2026-10-29T03:00:59Z","writeTs":"2026-10-29T03:01:02Z"}],"hasMore":false}
```

Source columns: `machine_id`, `line`, `day`, `ts`, `health`, `z_vibration`, `z_temp`, `z_current`, `z_max`, `last_event_ts`, `write_ts`. Overview fetches latest row per configured machine (12 bounded reads); a 24-hour trend may need two days and multiple truncated ranges. No full-table health scan.

### 4.4. BR4 — Repair plan

`GET /api/v1/maintenance/repair-plans?day=2026-10-29`

```json
{"day":"2026-10-29","planTs":"2026-10-29T03:00:00Z","items":[{"rank":1,"machineId":"L1-CAPPER","line":"L1","risk":0.7,"healthNow":72.0,"healthSlope24h":-0.5,"daysSinceMaint":12.0,"nextStopTs":"2026-10-29T05:00:00Z","reason":"Example reason supplied by Spark","writeTs":"2026-10-29T03:00:05Z"}],"hasMore":false}
```

Sources: `day`, `plan_ts`, `rank`, `machine_id`, `line`, `risk`, `health_now`, `health_slope_24h`, `days_since_maint`, `next_stop_ts`, `reason`, `write_ts`. `risk=0.7` is an example, not a declared probability scale; BR4 owner must confirm its range/meaning. healthSlope24h is health points/hour per CQL comment. Frontend must not label risk as failure probability without that agreement.

### 4.5. BR5 — Defects, bottles và alerts

`GET /api/v1/quality/defect-rates?line=L1&day=2026-10-29`

```json
{"items":[{"line":"L1","day":"2026-10-29","minuteTs":"2026-10-29T03:00:00Z","total":100,"defects":2,"defectRate":0.02,"defectsByType":{"MISSING_CAP":2},"lastEventTs":"2026-10-29T03:00:59Z","writeTs":"2026-10-29T03:01:02Z"}],"hasMore":false}
```

Source: `line`, `day`, `minute_ts`, `total`, `defects`, `defect_rate`, `defects_by_type`, `last_event_ts`, `write_ts`.

`GET /api/v1/quality/defective-bottles?line=L1&day=2026-10-29`

```json
{"items":[{"line":"L1","day":"2026-10-29","ts":"2026-10-29T03:00:30Z","bottleId":"BOTTLE-001","batchId":"BATCH-001","result":"MISSING_CAP","score":0.97,"writeTs":"2026-10-29T03:00:35Z"}],"hasMore":false}
```

Source: `line`, `day`, `ts`, `bottle_id`, `batch_id`, `result`, `score`, `write_ts`. Result codes/score meaning require QC owner confirmation. Quality alerts use the shared alert DTO and target partition, with kind such as DEFECT_RATE_HIGH supplied by Spark.

### 4.6. BR6 — Batch trace

`GET /api/v1/quality/batches/BATCH-001/trace`

```json
{"batchId":"BATCH-001","line":"L1","product":"DEMO_PRODUCT","startTs":"2026-10-29T02:00:00Z","endTs":null,"lots":{"CAP":"LOT-001"},"bottlesTotal":100,"defects":2,"defectRate":0.02,"vibrationAvg":0.45,"tempAvg":55.0,"pressureAvg":3.2,"currentAvg":12.0,"worstMachine":"L1-CAPPER","writeTs":"2026-10-29T03:01:02Z"}
```

Source: all corresponding snake_case columns of `batch_trace`. `lots` is a material→lot ID JSON object, matching CQL map (the raw MES event uses an array; Spark converts it). `endTs=null` can mean a running batch. No API join back to Kafka or raw sensor records.

### 4.7. BR7 — Inventory và shortage alerts

`GET /api/v1/supply/inventory?materials=CAP&solution=A`

```json
{"items":[{"material":"CAP","qtyOnHand":10000.0,"consumedLastMin":20.0,"demandNext8h":12000.0,"hoursLeft":6.6666666667,"reorderPoint":2000.0,"leadTimeDays":2,"lastEventTs":"2026-10-29T03:00:00Z","writeTs":"2026-10-29T03:00:05Z"}],"missingMaterials":[]}
```

Source: `material`, `qty_on_hand`, `consumed_last_min`, `demand_next_8h`, `hours_left`, `reorder_point`, `lead_time_days`, `last_event_ts`, `write_ts`. Numeric sample is illustrative, **not a chosen formula for BR7**. Snapshot/receipt/consumption and zero-consumption handling must be decided in BR7-01. Unit comes from the agreed material catalogue; CQL currently has no unit column.

`GET /api/v1/supply/alerts?target=CAP&day=2026-10-29` returns shared alert DTO with MATERIAL_SHORTAGE/BR7. Until BR7-01 defines value/threshold semantics, show its message and do not label value as shortage quantity. No `shortageQty` field is invented or computed in Spring; a numeric shortage display needs a confirmed Spark→alert contract or separately reviewed schema change.

### 4.8. BR8 — Material forecast

`GET /api/v1/supply/forecast?material=CAP&fromDate=2026-10-30&toDate=2026-11-01`

```json
{"items":[{"material":"CAP","forecastDate":"2026-10-30","forecastQty":1100.0,"ma7Daily":1100.0,"qtyOnHand":10000.0,"reorderDate":null,"leadTimeDays":2,"generatedTs":"2026-10-29T03:00:00Z","writeTs":"2026-10-29T03:00:05Z"}],"missingDates":["2026-10-31","2026-11-01"]}
```

Source: `material`, `forecast_date`, `forecast_qty`, `ma7_daily`, `qty_on_hand`, `reorder_date`, `lead_time_days`, `generated_ts`, `write_ts`. Missing dates are explicit; do not generate predictions in Spring to fill them. MA7 input policy, reorder-date formula and null semantics require BR8-01 agreement; this example does not decide them.

## 5. HTTP errors, empty và thiếu dữ liệu

| Status / code | Behavior |
|---|---|
| 200 SUCCESS | Collection empty → items=[]; missing inventory/forecast reflected in missingMaterials/missingDates; never zero-fill |
| 400 INVALID_REQUEST | Missing partition inputs, invalid date/ID/solution/limit, range outside selected day or invalid material list |
| 404 NOT_FOUND | Batch trace by ID has no row; collection endpoints use 200 empty |
| 503 DATA_SOURCE_UNAVAILABLE | Cassandra unavailable/query timeout, no silent mock fallback |
| 500 INTERNAL_ERROR | Unexpected application error; do not expose CQL, stack trace, contact points or credentials |

Error envelope (request field names only in errors):

```json
{"code":"INVALID_REQUEST","message":"Invalid request parameters","data":null,"errors":[{"field":"day","message":"Required, format YYYY-MM-DD"}],"timestamp":"2026-10-29T03:02:00Z"}
```

Mock mode must be clearly indicated in success metadata/UI. Real-source failures return actual HTTP error status, not HTTP 200 with code ERROR.

## 6. Validation và giới hạn trước implementation

APP-01 checks: paths/links resolve; 11 GET routes cover BR1–BR8; each JSON parses; every projected DTO field maps to an existing CQL column; no repository queries omit required partition inputs. These are document checks, not HTTP/Cassandra integration tests.

Tests cover missing day→400; A/B read different seeded rows; database failure→503; empty data stays empty; two repair plan versions never mix; alerts with same ts/different kind remain separate; hasMore reflects bounded reads; material reads only selected keys; invalid solution rejected. Plant-day UTC boundaries are covered. A/B switching while browser polling remains a frontend integration check.

Decisions still owned by later tasks: UI-01 framework agreement; GEN-01 simulator plugin readiness (currently README only); GEN-02 material/BOM catalogue; BR7-01 inventory/shortage semantics; BR8-01 history/forecast rules; BR1–BR6 owners' metric ranges, result codes and alert targets. These must be settled before the respective business logic/labels are implemented; the backend only returns the stored projections. Repositories use the Apache Cassandra Java driver directly for explicit composite-key queries, with lazy session creation, prepared bind parameters and a table/keyspace allowlist.
