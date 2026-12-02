# Báo cáo cá nhân — Lab 18: Data Pipelines

## 1. Thông tin

- Họ và tên: Đỗ Cao Cường
- MSSV: 2A202603612
- Lớp: K5 · L3/L4 · Track2 · Day18
- Repo bài nộp: `K5-L3L4-Track2-Day18-DoCaoCuong-2A202603612-Data-Pipelines` (tên thư mục local; cần đối chiếu với tên repo GitHub trước khi nộp LMS)
- Commit được nộp: `ac76e77` (M5, chứa log). Các commit theo milestone: M1 `ce1bfbc`, M2 `aa5bba9`, M3 `8dbb0c1`, M4 `0adb76e`, M5 `ac76e77`.
- Môi trường: Python 3.14.8, macOS 27.0.1, pytest 8.4.2 (`.venv`, cài từ `lab/config/requirements.txt`).

## 2. Tóm tắt cách làm

Toàn bộ code nằm trong `lab/src/template.py` (7 TODO); `pipeline_engine.py`, dữ liệu và test không bị sửa (`check_frozen.py`: FROZEN OK 17/17).
Luồng: ghi nguồn (SQLite) → WAL/replication slot → CDC envelope (hoặc outbox → broker theo `aggregateid`) → consumer at-least-once → sink merge/append. Consumer ghi sink trước, chỉ commit offset sau khi cả batch xong; vì vậy crash giữa batch gây replay từ offset chưa commit.
Giới hạn: SQLite/Kafka/WAL/registry là mô phỏng giảng dạy, không thay thế Postgres/Kafka/Debezium thật.

## 3. Kết quả và bằng chứng

Log thật: `lab/results/pytest-core.txt` (10 passed) và `lab/results/pytest-edge.txt` (18 passed), tạo bằng `tee`, exit code 0.

### M1 — Delete Visibility (commit `ce1bfbc`)
Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` → 2 passed.
Batch trả 9 shipment_id (không có `LX-DEL-001`), `batch_saw_delete=False`, `batch_saw_intermediate_failed=False` vì chỉ còn trạng thái cuối `COD_COLLECTED`. CDC có 1 sự kiện `op='d'`, 1 tombstone (`value=None`) và chuỗi trạng thái `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`. Slot được tạo trước khi nạp dữ liệu, nếu không WAL sẽ không được ghi nhận cho slot.

### M2 — Transactional Outbox (commit `aa5bba9`)
Lệnh: `-k m2` → 3 passed.
Khi `fail_after_order=True`: `RuntimeError("Simulated mid-tx failure")`, sau đó `cod_shipments` = 0 dòng và `outbox_events` = 0 dòng (rollback cả hai). Khi thành công: 1 dòng mỗi bảng. Routing: topic `logix.outbox.event.<aggregatetype>`, key `str(aggregateid)`, value là payload đã `json.loads`, headers `event_id` và `event_type`.

### M3 — Crash-and-Replay (commit `8dbb0c1`)
Lệnh: `-k m3` → 2 passed. Crash sau 4 thông điệp, trước commit offset, rồi replay từ offset 0.

| Lượt | Dòng | Tổng COD (VND) | SHA-256 (rút gọn) |
|---|---:|---:|---|
| 1. Merge không crash (golden) | 5 | 2.650.000 | `f5f29671…` |
| 2. Merge crash + replay | 5 | 2.650.000 | `f5f29671…` (khớp golden) |
| 3. Append không crash | 12 | 7.850.000 | `36500a95…` |
| 4. Append crash + replay | 16 | 10.900.000 | `dee53df5…` |

Phân tách sai số của append: (a) do kiểu sink, 12 − 5 = 7 dòng và 7.850.000 − 2.650.000 = 5.200.000 VND lệch so với golden, vì append lưu mọi lần cập nhật và không xử lý delete; (b) do replay, 16 − 12 = 4 dòng (`replay_extra_rows=4`) và 10.900.000 − 7.850.000 = 3.050.000 VND. Merge chịu được replay nhờ upsert theo khóa cùng LSN guard; tombstone được bỏ qua an toàn (`value is None`) và vẫn tính là đã xử lý.

### M4 — Replication Slot Hygiene (commit `0adb76e`)
Lệnh: `-k m4` → 1 passed. Pause connector rồi ghi 12 noise × 4096 B: lag = 50.918 B > 32.768 → `alert_triggered=True`. Resume + heartbeat: lag = 0. Drop slot + reclaim WAL: retained WAL = 0.

### M5 — Schema Evolution BACKWARD (commit `ac76e77`)
Lệnh: `-k m5` → 2 passed. v1 chấp nhận (version 1); v2 thêm `cod_fee_vnd` có default, chấp nhận (version 2); v3 bị từ chối, field `customs_clearance_code` ("new and required without a default value"); v4 bị từ chối, field `cod_amount_vnd` (đổi type `int` → `string`). Version không tăng khi bị từ chối. Đây chỉ là tập quy tắc BACKWARD giản lược, không phải toàn bộ quy tắc Avro/Schema Registry production.

### Tham khảo Docker/dbt
Không thực hiện (stretch tùy chọn, không có điểm).

## 4. Quyết định kỹ thuật

Offset chỉ được commit sau vòng `for`, không đặt trong `finally`. Đánh đổi: crash gây replay các thông điệp đã ghi vào sink (at-least-once), nên sink phải idempotent. Chọn lỗi crash được ném sau khi ghi sink của thông điệp thứ N để mô phỏng đúng trường hợp "đã ghi nhưng chưa commit". Trong production, việc này tương ứng với consumer group offset của Kafka; ở đây chỉ là mô hình trong bộ nhớ.

## 5. Khó khăn và cách xử lý

`pytest` chưa được cài ở lần chạy đầu (`No module named pytest`); xử lý bằng cách tạo `.venv` và cài `lab/config/requirements.txt`. Không gặp lỗi logic nào khác ở các test.

## 6. Tự đánh giá và sử dụng AI

Tự đánh giá theo RUBRIC: CP1–CP5 đều có code, commit và log; 10/10 autograder và 18/18 edge/FROZEN đạt. Chưa có phần nào được khai là chưa đạt; điểm chính thức do TA quyết định sau vấn đáp.
Công cụ AI: Claude Code (Anthropic) được dùng để đọc đề, viết code cho 7 TODO và soạn bản nháp báo cáo này; kết quả và số liệu trong báo cáo lấy từ lần chạy thật ở trên. Tôi cần tự đọc lại và hiểu từng hàm để giải thích được khi vấn đáp.

## 7. Tài liệu tham khảo

- [PostgreSQL logical decoding](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html)
- [Debezium Outbox Event Router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)
- Tài liệu trong repo: `docs/student_guide.md`, `docs/RUBRIC.md`, `docs/references/README.md`
