# Quy ước Cassandra

## Keyspace

| Keyspace | Dùng cho |
|---|---|
| `plant` | Giải pháp A (streaming liên tục), ứng dụng Streamlit đọc mặc định |
| `plant_b` | Giải pháp B (batch theo lịch), cùng bộ bảng để so sánh |

Script: `cassandra/keyspaces.cql` tạo keyspace, `cassandra/tables.cql` tạo bảng (không ghi tên keyspace),
`cassandra/init.sh` chạy cả hai cho `plant` và `plant_b`. Mọi lệnh dùng `IF NOT EXISTS` nên chạy lại an toàn.

## Thiết kế theo truy vấn

Cassandra không join và chỉ lọc hiệu quả theo khóa, nên mỗi bảng phục vụ đúng một truy vấn của ứng dụng.
Bắt đầu từ câu hỏi màn hình cần trả lời, rồi chọn partition key và clustering key.

### Chuỗi thời gian: `((entity_id, day), ts)`

- Partition key ghép `entity_id` với `day` để một partition không lớn mãi (một máy, một ngày,
  1440 dòng nếu ghi mỗi phút).
- Clustering `ts DESC` để đọc dòng mới nhất trước, không cần sắp xếp.
- `day` là ngày theo múi giờ nhà máy (`PLANT_TZ`, mặc định `Asia/Ho_Chi_Minh`). Spark tính bằng
  `day_of()`; ứng dụng phải tính `day` cùng múi giờ.

Ví dụ trang Production lấy 60 phút OEE gần nhất của line L1:

```sql
SELECT minute_ts, oee, availability, performance, quality
FROM oee_by_line WHERE line = 'L1' AND day = '2026-10-28' LIMIT 60;
```

Xu hướng 24 giờ vắt qua hai ngày: truy vấn hai partition (hôm nay và hôm qua) rồi ghép ở ứng dụng.

### Bảng tra cứu: một partition key

`batch_trace (batch_id)`, `inventory_now (material)`, `machine_baseline (machine_id)`: mỗi dòng là trạng
thái mới nhất của một thực thể, Spark upsert đè.

## Cột bắt buộc

| Cột | Ý nghĩa |
|---|---|
| `last_event_ts` | Event time mới nhất góp vào dòng (bảng chuỗi thời gian) |
| `write_ts` | Thời điểm Spark ghi, do `cassandra_writer()` thêm |

Độ trễ end-to-end của một dòng = `write_ts - last_event_ts`; bộ đo performance tính p50, p95 theo bảng.

## Danh sách bảng

| Bảng | Khóa chính | BR | Truy vấn của ứng dụng |
|---|---|---|---|
| `sensor_minute` | `((machine_id, day), minute_ts)` | mẫu | Biểu đồ cảm biến theo phút của một máy |
| `oee_by_line` | `((line, day), minute_ts)` | BR1 | Gauge OEE và đồ thị 60 phút của một line |
| `alerts` | `((target, day), ts, kind)` | BR2, BR5, BR7 | Cảnh báo mới nhất của một line, máy hoặc nguyên liệu |
| `machine_health` | `((machine_id, day), ts)` | BR3 | Health hiện tại và xu hướng 24 giờ của một máy |
| `machine_baseline` | `(machine_id)` | BR3 | Trung bình và độ lệch chuẩn từ seed để tính z-score |
| `maintenance_log` | `((machine_id), maint_ts)` | BR4 | Lần bảo trì gần nhất của một máy |
| `repair_plan` | `((day), plan_ts, rank)` | BR4 | Kế hoạch mới nhất trong ngày, xếp theo rank |
| `defect_rate` | `((line, day), minute_ts)` | BR5 | Đồ thị tỷ lệ lỗi theo phút của một line |
| `defective_bottles` | `((line, day), ts, bottle_id)` | BR5 | Danh sách chai lỗi mới nhất của một line |
| `batch_trace` | `(batch_id)` | BR6 | Tra một lô theo batch_id |
| `inventory_now` | `(material)` | BR7 | Tồn kho, nhu cầu 8 giờ, số giờ còn đủ |
| `material_forecast` | `((material), forecast_date)` | BR8 | Dự báo 3 ngày và ngày cần đặt hàng |

`repair_plan` dùng partition `day` thay vì `plan_ts` để đọc được kế hoạch mới nhất mà không cần biết
trước `plan_ts`:

```sql
SELECT * FROM repair_plan WHERE day = '2026-10-28' LIMIT 12;   -- plan_ts DESC, rank ASC
```

## Đổi bảng

Người làm BR sửa bảng của mình trong `cassandra/tables.cql` qua PR. Đổi khóa chính thì phải `DROP TABLE`
rồi tạo lại (Cassandra không cho sửa khóa chính), nhớ xóa checkpoint của job ghi bảng đó.
