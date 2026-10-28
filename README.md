# plant-stream

Mini project môn **CO5173 Data Engineering** (HK1 2026–2027): nền tảng dữ liệu streaming cho một
nhà máy nước giải khát. Simulator phát dữ liệu máy móc, kiểm tra chất lượng, lô sản xuất, kho và kế
hoạch vào Kafka; Spark Structured Streaming tính 8 business requirement (BR) và ghi Cassandra;
Streamlit hiển thị bốn trang cho bốn nhóm người dùng.

## Công nghệ

| Công nghệ | Vai trò |
|---|---|
| Apache Kafka | Nhận dữ liệu từ simulator, mỗi loại dữ liệu một topic, giữ log để phát lại |
| Spark Structured Streaming (PySpark) | Cửa sổ thời gian, join, ghi Cassandra; cùng code chạy streaming (giải pháp A) và batch (giải pháp B) |
| Apache Cassandra | Lưu kết quả 8 BR, bảng thiết kế theo truy vấn |
| Streamlit | Ứng dụng bốn trang: Production, Maintenance, QA, Supply |

Dữ liệu thô được ghi thêm ra Parquet theo giờ để tính lại offline và cho giải pháp B.

## Topic Kafka (contract giữa các thành viên)

| Topic | Key | Trường chính |
|---|---|---|
| `sensor-readings` | machine_id | ts, line, machine_id, seq_no, state, bottle_count, vibration, temp, pressure, current |
| `qc-results` | line | ts, line, bottle_id, batch_id, result, score |
| `mes-batches` | batch_id | batch_id, line, product, start_ts, end_ts, lots |
| `erp-inventory` | material | ts, material, qty_received, qty_on_hand, reorder_point, lead_time_days |
| `production-plan` | line | shift_date, shift, line, product, target_bottles |

## Tám BR

| BR | Người làm | Bảng Cassandra | Trang |
|---|---|---|---|
| BR1 Live OEE theo line | TV1 | `oee_by_line` | Production |
| BR2 Cảnh báo dừng máy | TV1 | `alerts` | Production |
| BR3 Health score theo máy | TV2 | `machine_health` | Maintenance |
| BR4 Kế hoạch sửa theo rủi ro | TV2 | `repair_plan` | Maintenance |
| BR5 Phát hiện chai lỗi | TV3 | `defect_rate`, `defective_bottles` | QA |
| BR6 Truy vết lô lỗi | TV3 | `batch_trace` | QA |
| BR7 Cảnh báo thiếu nguyên liệu | TV4 | `inventory_now`, `alerts` | Supply |
| BR8 Dự báo tiêu thụ | TV4 | `material_forecast` | Supply |

## Phân công và branch

| Thành viên | Nhóm người dùng | Việc nền tảng | Branch |
|---|---|---|---|
| TV1 | Production manager (BR1, BR2) | Docker Compose, Kafka, simulator, contract topic, đo correctness | `feature/tv1-ingestion` |
| TV2 | Maintenance engineer (BR3, BR4) | Khung job Spark, keyspace và bảng Cassandra, ghi Parquet | `feature/tv2-spark-cassandra` |
| TV3 | QA staff (BR5, BR6) | Giải pháp B (batch), đo performance, thí nghiệm A và B | `feature/tv3-batch-eval` |
| TV4 | Supply planner (BR7, BR8) | Khung Streamlit, giao diện, ghép báo cáo và video | `feature/tv4-app` |

## Quy trình làm việc

- `main` được bảo vệ: chỉ merge qua pull request, cần ít nhất 1 approve, không force push, không xóa.
- Mỗi người làm trên branch của mình, rebase hoặc merge `main` thường xuyên, mở PR khi một phần chạy được.
- Không commit `checkpoints/`, `data/`, `.venv/` (đã có trong `.gitignore`).

## Cấu trúc thư mục (sau khi các PR được merge)

```
cassandra/   keyspace và bảng CQL cho 8 BR
spark/       khung job Spark (common/) và các job (jobs/)
tools/       tạo topic, producer mẫu, kiểm tra Cassandra
docs/        hướng dẫn viết job Spark, quy ước Cassandra
simulator/   simulator và generator các topic (TV1, TV3, TV4)
app/         ứng dụng Streamlit (TV4)
```

## Chạy thử môi trường dev

Cần Docker Desktop và Python 3.11.

```bash
docker compose -f docker-compose.dev.yml up -d          # Kafka, Cassandra, tạo topic và bảng
python3.11 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
python tools/produce_sample.py                           # phát sensor-readings giả cho 12 máy
docker compose -f docker-compose.dev.yml run --rm spark template_job
python tools/check_cassandra.py sensor_minute
```

Chi tiết trong `docs/spark-job-guide.md` và `docs/cassandra-conventions.md`.
