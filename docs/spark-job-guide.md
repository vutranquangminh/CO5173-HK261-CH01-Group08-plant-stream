# Hướng dẫn viết job Spark

Mọi job dùng chung khung trong `spark/common/`. Mỗi BR là một file trong `spark/jobs/`, ghi vào một
hoặc vài bảng Cassandra.

## Thành phần

| File | Nội dung |
|---|---|
| `spark/common/config.py` | Cấu hình từ biến môi trường (Kafka, Cassandra, keyspace, chế độ chạy, watermark, checkpoint) |
| `spark/common/schemas.py` | Tên topic và schema JSON của năm topic, khớp contract |
| `spark/common/session.py` | `get_spark()`: SparkSession có cấu hình Cassandra và múi giờ nhà máy |
| `spark/common/streaming.py` | `read_topic()`, `start_cassandra()`, `start_parquet()`, `await_all()`, `day_of()` |
| `spark/jobs/template_job.py` | Job mẫu để copy: sensor-readings, cửa sổ 1 phút theo máy, bảng `sensor_minute` |
| `spark/jobs/raw_to_parquet.py` | Ghi dữ liệu thô năm topic ra Parquet theo giờ |
| `spark/submit.sh` | Gọi `spark-submit` với gói Kafka và Cassandra connector |

## Chạy

Trong Docker (không cần Java/Spark trên máy):

```bash
docker compose -f docker-compose.dev.yml up -d
docker compose -f docker-compose.dev.yml run --rm spark template_job
docker compose -f docker-compose.dev.yml run --rm --service-ports spark template_job   # mở Spark UI ở :4040
```

Trên máy host (Java 17, Python 3.11, `pip install -r requirements.txt`):

```bash
bash spark/submit.sh template_job
```

Lần đầu `--packages` tải connector từ Maven nên mất một lúc; trong Docker được cache ở volume `ivy-cache`.

## Biến môi trường

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `127.0.0.1:9092` | Trong compose là `kafka:29092` |
| `CASSANDRA_HOST` | `localhost` | Trong compose là `cassandra` |
| `KEYSPACE` | `plant` | `plant` cho giải pháp A, `plant_b` cho giải pháp B |
| `RUN_MODE` | `stream` | `stream`: trigger mỗi `TRIGGER_SECONDS`; `batch`: `availableNow`, xử lý hết rồi thoát |
| `TRIGGER_SECONDS` | `5` | Chu kỳ micro-batch của giải pháp A |
| `WATERMARK` | `30 seconds` | Độ trễ tối đa chấp nhận cho dữ liệu đến muộn |
| `STARTING_OFFSETS` | `earliest` | Chỉ có tác dụng lần chạy đầu, sau đó Spark đọc offset trong checkpoint |
| `PLANT_TZ` | `Asia/Ho_Chi_Minh` | Múi giờ tính cột `day` |
| `CHECKPOINT_ROOT` | `./checkpoints` | Checkpoint ở `<root>/<keyspace>/<job>/<sink>` |
| `PARQUET_ROOT` | `./data/raw` | Thư mục Parquet thô |

## Giải pháp A và B dùng cùng code

```bash
# A: chạy liên tục
bash spark/submit.sh template_job
# B: chạy theo lịch (cron mỗi 10 phút), mỗi lần xử lý phần dữ liệu mới rồi thoát
KEYSPACE=plant_b RUN_MODE=batch bash spark/submit.sh template_job
```

Hai chế độ có checkpoint riêng (theo keyspace) nên không ảnh hưởng nhau. Chỉ trigger khác nhau, logic
xử lý giống hệt, vì vậy so sánh A và B công bằng.

## Viết job cho BR mới

1. Thêm bảng vào `cassandra/tables.cql` theo `docs/cassandra-conventions.md`, chạy lại
   `docker compose -f docker-compose.dev.yml run --rm cassandra-init` (tạo bảng là idempotent).
2. Copy `spark/jobs/template_job.py` thành `spark/jobs/brX_<tên>.py`, đổi `JOB` và `TABLE`.
3. Viết `transform()`. DataFrame cuối phải chỉ có các cột của bảng; `write_ts` do sink tự thêm.
4. Nhiều bảng trong một job: gọi `start_cassandra()` cho từng bảng, đưa hết vào `await_all()`.
5. Join hai stream (ví dụ OEE cần sensor-readings và qc-results): đặt watermark cho cả hai phía
   và aggregate mỗi phía theo cùng cửa sổ trước khi join, hoặc join trong `foreachBatch`.

## Quy ước xử lý

- **Event time**: luôn dùng cột `ts` của bản ghi, không dùng thời gian xử lý.
- **Dữ liệu đến trễ**: `withWatermark("ts", WATERMARK)` trước `groupBy(window(...))`. Bản ghi trễ hơn
  watermark bị bỏ; trong khoảng watermark, cửa sổ được tính lại và upsert đè dòng cũ.
- **Output mode**: dùng `update` cho aggregate (dòng cửa sổ được ghi lại mỗi lần thay đổi). Dùng
  `append` khi chỉ muốn ghi một lần lúc cửa sổ đóng (trễ thêm bằng watermark).
- **Không trùng khi chạy lại**: checkpoint lưu offset Kafka; nếu job chết giữa chừng, micro-batch chưa
  commit được chạy lại, nhưng Cassandra upsert theo khóa chính nên kết quả không trùng.
- **Độ trễ**: giữ `max(ts)` của cửa sổ thành `last_event_ts`; độ trễ end-to-end =
  `write_ts - last_event_ts`.
- **Xóa checkpoint** khi đổi logic aggregate hoặc schema state (Spark không cho đổi): xóa
  `checkpoints/<keyspace>/<job>/`, job đọc lại từ `STARTING_OFFSETS`.

## Parquet thô

`raw_to_parquet` ghi năm topic vào `data/raw/<topic>/dt=<ngày>/hour=<giờ>/`, gồm mọi trường của
contract và `kafka_ts`, `partition`, `offset`. Đọc lại bằng pandas:

```python
import pandas as pd
df = pd.read_parquet("data/raw/sensor-readings", filters=[("dt", "=", "2026-10-28")])
```
