## 3.x. Phương án thay thế B: xử lý theo lịch

> Phần bổ sung cho mục 3 do chủ mục #14 biên tập khi ghép báo cáo. Phần này chỉ
> mô tả phương án B và cách so sánh, không thay thế phần kiến trúc chính của #14.

### Thay đổi so với phương án đã trình bày

Trong bài thuyết trình ban đầu, nhóm đề xuất **Hive batch chạy mỗi giờ**: dữ
liệu có thể phải chờ đến đợt chạy kế tiếp, nên độ trễ kỳ vọng ở bậc **khoảng một
giờ**, cộng thêm thời gian xử lý. Đó là ước tính thiết kế, **không phải kết quả
đo**. Phương án này khác A cả động cơ xử lý lẫn lịch chạy; nếu so sánh kết quả
với A, khó tách ảnh hưởng của động cơ ra khỏi ảnh hưởng của lịch. Nhóm đã đổi B
thành **cùng mã Spark với A, chạy `AvailableNow` theo lịch mỗi 10 phút**. Không
còn dùng Hive làm động cơ của B. Mốc 10 phút cũng là cấu hình dự kiến, không
phải số đo độ trễ thực tế.

### Kiến trúc và biến được thay đổi

Hai phương án dùng cùng nguồn sự kiện Kafka, định dạng đầu vào, logic biến đổi
BR, Spark Structured Streaming và lược đồ Cassandra. A có `RUN_MODE=stream`,
`KEYSPACE=plant`: Spark chạy liên tục với processing-time trigger mặc định 5
giây. B dùng `RUN_MODE=batch`, `KEYSPACE=plant_b`: mỗi lần chạy dùng trigger
`AvailableNow` để đọc hết những offset hiện có rồi kết thúc; bộ lập lịch #18
dự kiến khởi chạy lại sau mỗi 600 giây. Như vậy biến can thiệp chính là **cách
lập lịch/chu kỳ cập nhật**, thay vì thay cả động cơ tính toán. Các checkpoint
được tách theo `checkpoints/<keyspace>/<job>/<sink>` để A và B không chia sẻ
offset; hai keyspace chứa bảng cùng cấu trúc. Cùng mã không đồng nghĩa kết quả
tự động giống nhau: watermark, cửa sổ, thứ tự đến và thời điểm batch kết thúc
vẫn phải kiểm chứng bằng fixture chung.

| Thành phần | A — streaming | B — scheduled `AvailableNow` |
| --- | --- | --- |
| Spark job và phép tính | Cùng một tập job | Cùng một tập job |
| Trigger | Processing time, mặc định 5 giây | Hết offset hiện có rồi dừng; gọi lại dự kiến mỗi 600 giây |
| Cassandra | `plant` | `plant_b` |
| Checkpoint | `checkpoints/plant/...` | `checkpoints/plant_b/...` |
| Độ mới dữ liệu | Cần đo từ event time đến write time | Có thêm thời gian chờ lịch và thời gian chạy; cần đo, không mặc định là đúng 600 giây |

### Điều kiện so sánh công bằng và tình trạng triển khai

Dùng **cùng fixture cố định**, cùng seed, timestamp, thứ tự và khoảng cách phát,
độ lớn tải, lược đồ, cấu hình phần cứng và quy tắc BR; đối chiếu SHA-256 fixture
và phạm vi Kafka offsets. Tách dữ liệu cũ/keyspace/checkpoint trước mỗi run;
chờ B xử lý xong **cùng phạm vi sự kiện** với A trước khi so kết quả. Đo cả
thời gian chờ lịch của B thay vì chỉ đo lúc Spark đang hoạt động. Nếu một lần B
chạy quá 10 phút, ghi nhận slot bị lỡ chứ không giả định B luôn bắt kịp. Lặp
ba lần cho mỗi mức tải 12/48/120 máy sau warm-up theo kế hoạch #32.

**Trạng thái tại thời điểm viết:** mã Java trên `origin/main` đã có cả hai
trigger và phân tách checkpoint/keyspace (`spark/.../Config.java`,
`spark/.../Streams.java`). Scheduler 10 phút của #18 nằm trên nhánh riêng,
chưa được xác minh đã tích hợp với bản Java; không có bằng chứng hai lần chạy
thật liên tiếp tạo dữ liệu ở `plant_b` trong nhánh này. Vì vậy không tuyên bố
phương án B đã đạt acceptance hay nhanh/chậm hơn A. Mục 5 ghi rõ những bằng
chứng còn thiếu trước khi công bố kết luận.