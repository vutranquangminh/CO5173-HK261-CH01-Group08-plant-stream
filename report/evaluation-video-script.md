# Lời dẫn cho đoạn video đánh giá (#21)

> Kịch bản cho #28 dựng video, không phải video đã quay. Đọc bảng đúng trạng
> thái thực tế khi quay; chỉ phát biểu kết quả đo khi có file raw và đồng thuận
> ngưỡng ở #32. Gợi ý độ dài: 2–3 phút trong video chung 20–30 phút.

**[Slide 1 — 35–45 giây]** “Chúng tôi có hai cách chạy cùng pipeline. Ở bài
thuyết trình trước, phương án B là Hive batch theo giờ, với độ trễ *kỳ vọng*
ở bậc một giờ cộng thời gian xử lý. Nhóm chuyển sang cùng mã Spark như A, nhưng
chạy `AvailableNow` theo lịch 10 phút và ghi vào `plant_b`. A chạy liên tục,
ghi vào `plant`. Thay đổi này giúp tập trung so sánh lịch cập nhật thay vì vừa
đổi lịch vừa đổi công cụ; chưa có số đo nào chứng minh độ trễ thực tế bằng 10
phút.”

**[Slide 2 — 45–60 giây]** “Chúng tôi định nghĩa 10 tiêu chí trước khi đo:
bốn tiêu chí về độ đúng, ba về hiệu năng, ba về hiệu quả sử dụng. Một run chỉ
so sánh được khi hai bên dùng cùng fixture, cùng event time và phạm vi Kafka;
kết quả A ở `plant` và B ở `plant_b` phải cùng tập sự kiện. Đo hiệu năng ở
12, 48 và 120 máy, ba lần ở mỗi mức, tính cả thời gian chờ lịch B. Kiểm tra
độ đúng với oracle độc lập, không lấy kết quả A làm chuẩn cho B. Kiểm tra hiệu
quả bằng minh chứng 8 BR, 4 kịch bản và thời gian hiển thị từng trang.”

**[Slide 3 — 45–60 giây, bản hiện tại]** “Ở thời điểm ghi hình bản nháp, bảng
so sánh đánh dấu BLOCKED cho cả hai phương án trên cả 10 tiêu chí: kế hoạch
ngưỡng còn chờ duyệt, bộ đo và công cụ A/B chưa có dữ liệu chạy thực tế được
đối chiếu trên bản triển khai hiện tại. BLOCKED không phải thất bại của thuật
toán và không phải số 0. Chúng tôi chưa kết luận phương án nào hơn; các run
thật, biểu đồ và minh chứng từng BR sẽ được cập nhật tại `eval/results/` trước
khi báo cáo kết quả cuối cùng.”

**Khi đã có số đo:** thay đúng đoạn slide 3 bằng số liệu từ bảng #20, đọc rõ
run ID, workload, p50/p95, đơn vị, tính đủ ba run và bằng chứng oracle/ảnh UI;
không giữ lời dẫn “chưa có dữ liệu” nếu thực tế đã cập nhật. Không tự suy ra
PASS chỉ vì một run hoặc một BR thành công.