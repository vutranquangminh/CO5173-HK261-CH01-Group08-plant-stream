# 5. Đánh giá giải pháp A và B

## 5.1. Nguyên tắc và tình trạng bằng chứng

Tiêu chí dưới đây được xác định **trước khi đo** trong kế hoạch #32, bản đề
xuất `bb79973` (`docs/reference/04-evaluation-plan.md` trên nhánh #32). Mục
tiêu số trong bản đề xuất **chưa được nhóm phê duyệt**; không dùng chúng để
kết luận đạt/không đạt. Các bảng hiện có trên nhánh #20
(`eval/results/ab_comparison.csv`, snapshot commit `57427d3`) chứa đủ 10 tiêu
chí nhưng cả A và B đều `BLOCKED` vì thiếu phép đo gốc và phê duyệt. Đường
dẫn đó là **nguồn dự kiến sau khi tích hợp**, không phải file kết quả có sẵn
trên `origin/main` hay nhánh báo cáo này. `N/A` ở đây là **chưa có dữ liệu**,
không phải số đo bằng không. Bảng trong mục 5.3 ghi trạng thái tại thời điểm
viết; khi có kết quả, thay bằng số đo thật, run ID, đơn vị và liên kết bằng
chứng; không lấy kỳ vọng thiết kế làm kết quả.

Quy trình dự kiến: cố định fixture của **cả năm topic**, ghi seed, số sự kiện,
thời gian UTC, ID và SHA-256; phát lại cùng payload, event-time spacing, tải,
phân vùng và phạm vi offset cho A/B với dữ liệu sạch, cùng tài nguyên và
`PLANT_TZ=Asia/Ho_Chi_Minh`. Ghi phiên bản code/kế hoạch, phần cứng, giới hạn
tài nguyên, kiểm tra đồng bộ đồng hồ, lệnh thực thi và lỗi. Với hiệu năng, mỗi
mức 12/48/120 máy có ít nhất 2 phút warm-up, 15 phút tải ổn định và **ba run
độc lập**, so từng run và trung vị ba run. Không được đánh giá chỉ trên dữ liệu
máy nếu chưa có đủ QC/MES/ERP/plan; nếu không có dữ liệu đầu vào hoặc BR, đánh
dấu **blocked**, không ngoại suy. Phân định ba nhóm: *độ đúng dữ liệu* (#7),
*hiệu năng* (#19) và *hiệu quả hỗ trợ quyết định* (#20). #20 phải tổng hợp cùng
một phép đo A/B; các đề xuất ngưỡng chỉ có hiệu lực sau khi #32 được duyệt.

## 5.2. Định nghĩa, thước đo và cách đo (khóa trước khi chạy)

Mỗi dòng dưới đây tương ứng **một** tiêu chí của kế hoạch #32. Ngưỡng trong
cột cuối là **đề xuất chưa duyệt**, không phải kết quả đo.

| Nhóm / tiêu chí | Định nghĩa và metric | Phương pháp đo chung cho A và B | Mục tiêu đề xuất trong #32 |
| --- | --- | --- | --- |
| Độ đúng — Input completeness | So ID logic `(producer key, seq_no)` của từng topic/key trong manifest với phạm vi Kafka đã phát; số thiếu, trùng và ngoài dự kiến. | Đối chiếu producer acknowledgements, Kafka offsets/keys và bản ghi parse được theo run ID; `seq_no` chỉ liên tục trong cùng producer logic. | 0 thiếu, 0 ID trùng, 0 ngoài dự kiến. |
| Độ đúng — Processing completeness | Sự kiện hợp lệ phải được phản ánh đúng một lần ở đầu ra; số khóa đầu ra thiếu/thừa, parse rejection và sự kiện quá watermark. | Tạo oracle độc lập từ fixture, so tập khóa chính và giá trị cuối trong `plant`/`plant_b`; ghi riêng lý do loại bản ghi không hợp lệ/đến trễ. | 0 khóa thiếu/thừa không giải thích được; mọi loại trừ đều có lý do. |
| Độ đúng — Restart/idempotency | Sau restart/replay micro-batch chưa commit, không tạo bản ghi dư hoặc thay đổi giá trị cuối; số khóa/giá trị khác. | Ngắt job, khởi động lại từ cùng checkpoint; so khóa, row count và giá trị với lần chạy tham chiếu không gián đoạn, bỏ qua `write_ts`. | 0 khóa trùng và 0 giá trị cuối bị đổi. |
| Độ đúng — KPI accuracy | Đối chiếu 8 BR với oracle; sai số tuyệt đối count, sai số lớn nhất của rate/score/forecast và tập alert/trace. | Tính độc lập OEE từ delta và kế hoạch, health/repair, QC, lot, thiếu vật tư và forecast; so riêng mỗi keyspace với cùng oracle, không lấy A làm đáp án cho B. | Count/ID/loại/tập/thứ tự chính xác; sai số công thức tất định ≤ 1e-6 hoặc dung sai được duyệt riêng. |
| Hiệu năng — End-to-end latency | `write_ts - last_event_ts` (giây), p50/p95 theo bảng, mức tải và run; đo độ trễ từ **sự kiện đóng góp cuối**, không phải producer-to-screen. | Đọc Cassandra sau khi cả hai xử lý cùng phạm vi; bảng thiếu `last_event_ts` dùng `ts` và ghi nhãn khác; không bỏ số âm/ngoại lai, kiểm tra clock skew; với B tính cả chờ lịch, ghi thêm schedule-to-write. | p95 A ≤ 30/60/120 s, B ≤ 660/720/900 s tại 12/48/120 máy; p50 chỉ báo cáo. |
| Hiệu năng — Ingest/processing throughput | Tốc độ ID đầu vào hợp lệ duy nhất và bản ghi được xử lý cuối (sự kiện/s), lag Kafka đầu/cuối. | Đếm ID producer/Kafka và offset đã tiêu thụ trong 15 phút tải ổn định; theo topic, so backlog; với B báo cáo cả trung bình gồm thời gian rỗi và tốc độ lúc chạy. Không đánh đồng Kafka offset phát với số đã xử lý. | Đã tiêu thụ ≥ 99% dữ liệu hợp lệ khi drain xong; A không tăng lag kéo dài; B xong trước lịch kế tiếp. |
| Hiệu năng — CPU/RAM cost | CPU p95 theo % core được cấp, RAM peak/p95 MiB từng service và tổng footprint; số OOM/restart. | Lấy mẫu mỗi giây trong warm-up và steady load cho Kafka, Spark, Cassandra, app; ghi host/caps giống nhau cho A/B, quy đổi % CPU Docker theo hạn mức core trước khi đối chiếu. | 0 OOM/restart; RAM peak ≤ 90% limit; CPU p95 ≤ 80% core được cấp. |
| Hiệu quả — Eight-BR checklist | Số BR chứng minh đủ **đầu vào + dòng kết quả + quyết định người dùng** / 8. | Trên cùng fixture, chứng minh BR1 OEE, BR2 stop, BR3 health, BR4 repair, BR5 QC, BR6 trace, BR7 shortage, BR8 forecast; lưu input, expected value, ảnh/query từng BR và từng keyspace. | 8/8 mỗi phương án; BR chưa triển khai không được tính đạt. |
| Hiệu quả — Four user scenarios | Số tình huống người dùng thực sự ra quyết định được / 4, không chỉ nhìn thấy row. | Reviewer kiểm tra Production (stop/OEE), Maintenance (health/repair), QA (lỗi/alert/lot), Supply (shortage/forecast); xác minh bộ lọc line/day, timestamp, assertion theo BR và ảnh bằng chứng. | 4/4 mỗi phương án. |
| Hiệu quả — Page response time | Thời gian từ yêu cầu đến trang dùng được (giây): p50/p95 **mỗi trong 4 trang**, mỗi keyspace. | Warm app rồi đo 30 request/trang cùng ngày/line có dữ liệu; phân biệt backend/browser nếu có thể; ghi cache, refresh, query size; không chỉ đo HTTP status. | p95 < 2 s/trang, không lỗi/trắng khi dữ liệu phù hợp tồn tại. |

## 5.3. Kết quả A so với B — trạng thái chưa đo

| Tiêu chí (#32) | A (`plant`) | B (`plant_b`) | Bằng chứng/việc còn thiếu |
| --- | --- | --- | --- |
| Input completeness | BLOCKED — chưa có số thiếu/trùng/thừa | BLOCKED — chưa có số thiếu/trùng/thừa | Fixture + log ID/offset từ #7 và replay #20. |
| Processing completeness | BLOCKED — chưa có khóa thiếu/thừa | BLOCKED — chưa có khóa thiếu/thừa | Oracle/parse/late-event theo từng run từ #7. |
| Restart/idempotency | BLOCKED — chưa có kết quả restart | BLOCKED — chưa có kết quả restart | So trước/sau restart và lần tham chiếu (#7). |
| KPI accuracy | BLOCKED — chưa có sai số 8 BR | BLOCKED — chưa có sai số 8 BR | Oracle độc lập cho đủ 8 BR (#7). |
| End-to-end latency | BLOCKED — chưa có p50/p95 | BLOCKED — chưa có p50/p95 | Raw Cassandra, schedule B, ba run mỗi mức 12/48/120 (#18/#19/#20). |
| Ingest/processing throughput | BLOCKED — chưa có tốc độ/lag xác thực | BLOCKED — chưa có tốc độ/lag xác thực | ID duy nhất, consumed offsets, backlog và tốc độ lúc B chạy (#19/#20). |
| CPU/RAM cost | BLOCKED — chưa có % theo core cấp và RAM | BLOCKED — chưa có % theo core cấp và RAM | Stats, caps, host, OOM/restart cho cả hai (#19/#20). |
| Eight-BR checklist | BLOCKED — chưa có minh chứng 8/8 | BLOCKED — chưa có minh chứng 8/8 | Input, output và quyết định/BR (#20). |
| Four user scenarios | BLOCKED — chưa có minh chứng 4/4 | BLOCKED — chưa có minh chứng 4/4 | Reviewer + ảnh/bộ lọc/timestamp (#20). |
| Page response time | BLOCKED — chưa có p50/p95 bốn trang | BLOCKED — chưa có p50/p95 bốn trang | 30 lần/trang/keyspace, cache và browser render (#20). |

**Không có kết luận A nhanh hơn B hoặc B đạt mục tiêu** khi thiếu raw evidence.
Không dùng con số 5 giây/10 phút/1 giờ làm số đo thực nghiệm. Sau khi #32 được
duyệt và #7/#18/#19/#20 tích hợp với phiên bản Java, lấy kết quả có run ID và
đường dẫn raw từ `eval/results/`, kiểm tra đủ ba run ở mỗi mức tải, rồi cập nhật
**cả bảng này lẫn slide/video**. Với từng ngưỡng, chỉ ghi PASS/FAIL khi phép đo
và quy tắc đánh giá đã được kiểm chứng; giá trị còn thiếu giữ BLOCKED kèm issue
và lý do. Báo cáo giá trị từng run và trung vị, không xóa số âm hoặc run lỗi.