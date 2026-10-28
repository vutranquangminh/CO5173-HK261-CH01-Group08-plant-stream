## Thay đổi gì

<!-- BR nào, job/bảng/trang nào; gắn label tvX và brX -->

## Kiểm tra

- [ ] Chạy được với `docker compose -f docker-compose.dev.yml up -d`
- [ ] Job Spark ghi đúng bảng Cassandra (`python tools/check_cassandra.py <bảng>`)
- [ ] Đổi schema topic hoặc bảng dùng chung: đã gắn label `contract` và báo cả nhóm
- [ ] Không commit `checkpoints/`, `data/`, `.venv/`

## Ảnh màn hình hoặc kết quả

