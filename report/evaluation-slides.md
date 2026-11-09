# Nội dung slide cho đoạn đánh giá (#21)

> Dàn ý để người lắp ghép slide #28 sử dụng. Hiện là **đề xuất trình bày**, không
> phải file slide cuối cùng. Đổi mọi BLOCKED thành số liệu chỉ khi có raw
> evidence tương ứng trong `eval/results/` và target #32 đã được duyệt.

## Slide 1 — Vì sao có phương án B?

- A: Spark chạy liên tục (`plant`), trigger mặc định 5 giây.
- Thuyết trình trước: Hive batch mỗi giờ, **kỳ vọng** chờ đến khoảng một giờ
  cộng thời gian chạy; không có số đo xác nhận.
- Thiết kế sửa đổi: B dùng **cùng job Spark**, `AvailableNow` theo lịch 10 phút
  (`plant_b`). Lý do: giữ nguyên engine/logic, thay đổi lịch chạy để so sánh
  công bằng hơn. 10 phút là cấu hình dự kiến, **không phải latency đã đo**.
- Hình minh họa: cùng fixture → Kafka → hai chế độ Spark → hai keyspace.

## Slide 2 — Đo cùng đầu vào, đúng ba nhóm tiêu chí

- Độ đúng (4): completeness đầu vào/đầu ra, restart, sai số 8 BR.
- Hiệu năng (3): p50/p95 độ trễ, unique throughput + lag, CPU/RAM.
- Hiệu quả (3): 8 BR, 4 kịch bản người dùng, p50/p95 bốn trang.
- Đo cùng SHA-256 fixture, seed, offset, host, cấu hình và phạm vi; 12/48/120
  máy; ba lần/mức sau warm-up và 15 phút steady load. B bao gồm thời gian chờ
  lịch, không chỉ lúc Spark chạy.
- Nguồn phương pháp và target *đề xuất*: kế hoạch #32 (pending approval).

## Slide 3 — Bảng A/B và kết luận có điều kiện

- Trình chiếu bảng 10 tiêu chí ở `report/section-05-evaluation.md` (mục 5.3)
  hoặc bảng tổng hợp được tái tạo từ `eval/results/ab_comparison.csv` (#20)
  **sau khi #20 tích hợp**.
- Trạng thái hiện tại: 10/10 tiêu chí **BLOCKED cho cả A và B**; đây là số
  tiêu chí thiếu bằng chứng, **không** phải điểm hiệu năng/độ đúng.
- Chưa thể kết luận A nhanh hơn B hoặc B đạt ngưỡng; cần #7, #18, #19, #20 và
  approval #32. Khi có số đo thật, thay slide bằng p50/p95, tốc độ, chi phí,
  sai số, mức độ đáp ứng BR/kịch bản cùng run ID và đường dẫn bằng chứng.