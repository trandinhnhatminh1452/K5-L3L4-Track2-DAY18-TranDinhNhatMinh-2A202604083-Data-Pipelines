# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Trần Đinh Nhật Minh
- MSSV: 2A202604083
- Lớp: L3-4 Track2
- Repo bài nộp: [K5-L3L4-Track2-DAY18-TranDinhNhatMinh-2A202604083-Data-Pipelines](https://github.com/trandinhnhatminh1452/K5-L3L4-Track2-DAY18-TranDinhNhatMinh-2A202604083-Data-Pipelines.git)
- Commit được nộp: 208e251
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.13.5, Windows 11 (10.0.26300), pytest 8.4.2 (chạy trong `.venv`)

## 2. Tóm tắt cách làm

Lab mô phỏng một pipeline dữ liệu cho vận đơn COD của LogiX-VN: nguồn OLTP (SQLite mô phỏng Postgres có WAL, publication và replication slot) → CDC → outbox → Kafka mô phỏng → sink phân tích. Bài làm hoàn thiện 7 hàm TODO trong `lab/src/template.py` cho 5 milestone, không sửa engine, dữ liệu hay test.

- M1: so sánh nightly batch với CDC log-based để thấy batch bỏ sót delete và trạng thái trung gian.
- M2: ghi order và outbox trong cùng một transaction, rồi route outbox event sang Kafka theo `aggregateid`.
- M3: consumer at-least-once (ghi sink trước, commit offset sau), chạy bốn lượt đối chứng crash/replay.
- M4: mô phỏng connector dừng làm WAL bị giữ lại, rồi phục hồi bằng heartbeat hoặc drop slot.
- M5: kiểm tra schema evolution theo quy tắc BACKWARD giản lược.

Giới hạn: engine chỉ là mô phỏng bằng SQLite và Python thuần. Nó không thay thế một lượt vận hành Postgres, Kafka, Debezium thật. Ví dụ "lag" ở đây là tổng `payload_bytes` trong bảng `wal_log` chứ không phải byte WAL thật của Postgres.

## 3. Kết quả và bằng chứng

Code: [`../../lab/src/template.py`](../../lab/src/template.py). Log: [`pytest-core.txt`](../../lab/results/pytest-core.txt) (10 passed) và [`pytest-edge.txt`](../../lab/results/pytest-edge.txt) (18 passed). `python lab/tools/check_frozen.py` báo `FROZEN OK: 17/17`.

### M1 — Delete Visibility

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` → 2 passed.

Hàm nạp seed, tạo slot `logix_m1_slot`, cập nhật `LX-HOP-001` qua IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED, rồi hard-delete `LX-DEL-001`. Kết quả quan sát:

- Batch trả 9 vận đơn, không có `LX-DEL-001` và không có trạng thái `DELIVERY_FAILED`, vì batch chỉ thấy trạng thái cuối của bảng.
- CDC có 1 sự kiện delete (`op='d'`, `after=None`, `before` chứa `LX-DEL-001`) và 1 tombstone (`value=None`).
- CDC ghi lại đủ trạng thái của `LX-HOP-001`: CREATED, IN_TRANSIT, DELIVERY_FAILED, COD_COLLECTED.

### M2 — Transactional Outbox

Lệnh: `... -k m2 -q` → 3 passed.

- Ghi thành công: `cod_shipments` và `outbox_events` mỗi bảng có 1 dòng.
- Khi `fail_after_order=True`, hàm raise `RuntimeError` sau khi ghi order và trước khi ghi outbox. Transaction rollback nên cả hai bảng đều rỗng, không còn dual write.
- Routing: topic `logix.outbox.event.Shipment`, key là `aggregateid` (`LX-KEY-99`), headers có `event_id` và `event_type`. Ba event cùng key rơi vào cùng một partition nên giữ đúng thứ tự.

### M3 — Crash-and-Replay Proof

Lệnh: `... -k m3 -q` → 2 passed. Bốn lượt đối chứng (số liệu chạy thật, `crash_after_n=4`):

| Lượt | Số dòng | Tổng COD (đồng) | SHA-256 |
|---|---:|---:|---|
| 1. Golden: merge, không crash | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge + crash/replay | 5 | 2.650.000 | trùng golden |
| 3. Append, không crash (baseline) | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append + crash/replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Giải thích:

- Merge sau replay khớp golden (`merge_matches_golden=True`). Upsert theo `shipment_id` có guard LSN nên ghi lại cùng sự kiện không đổi kết quả, và mốc delete riêng ngăn replay làm `LX-2003` sống lại.
- Append lệch golden ngay cả khi không crash: 12 dòng so với 5. Nguyên nhân là append chỉ chèn thêm, không gộp các bản cập nhật của cùng vận đơn, không xử lý delete, và nhận cả bản trùng lsn 109. Đây là sai số do kiểu sink.
- Replay làm append tăng thêm đúng 4 dòng, từ 12 lên 16 (`replay_extra_rows=4`), tương ứng 4 thông điệp được xử lý trước khi crash. Đây là sai số tăng thêm do replay, tách khỏi sai số của kiểu sink nhờ lượt 3.
- Test edge `test_multiple_crashes_still_match_golden_checksum` (crash sau 2 và sau 8 thông điệp) cũng cho merge khớp golden.

### M4 — Replication Slot Hygiene

Lệnh: `... -k m4 -q` → 1 passed.

- Pause connector rồi ghi 12 sự kiện nhiễu: lag 50.918 byte, vượt ngưỡng 32.768 nên `alert_triggered=True`.
- Resume rồi heartbeat: lag về 0.
- Drop slot rồi reclaim: WAL còn giữ về 0.

Hai cách phục hồi chạy nối tiếp trên cùng một DB theo mô tả của đề. Trong thực tế drop slot chỉ nên dùng khi không cần duy trì lượt CDC đó, vì mất vị trí đọc.

### M5 — Schema Evolution BACKWARD

Lệnh: `... -k m5 -q` → 2 passed.

| Schema | Kết quả | Lý do |
|---|---|---|
| v1 | chấp nhận, version 1 | schema đầu tiên |
| v2 | chấp nhận, version 2 | thêm `cod_fee_vnd` có default 0 |
| v3 | từ chối, version không tăng | `customs_clearance_code`: field bắt buộc mới, không có default |
| v4 | từ chối, version không tăng | `cod_amount_vnd`: đổi type `int` → `string` |

Bộ kiểm này chỉ là quy tắc giản lược của lab, không phải toàn bộ quy tắc của Avro hay Schema Registry production. Việc xóa field chưa được kiểm tra.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)



## 4. Quyết định kỹ thuật

Quyết định ảnh hưởng nhiều nhất là thứ tự trong consumer: ghi sink trước, commit offset sau (at-least-once).

- Đầu vào: các message chưa commit, sắp xếp theo LSN. Đầu ra: sink đã áp dụng và offset được commit cho mọi partition đã chạm tới.
- Nếu crash trước khi commit, lần chạy lại đọc lại từ offset cũ nên một số sự kiện bị áp dụng hai lần. Sink merge chịu được việc này nhờ upsert có guard LSN, còn sink append thì không.
- Đánh đổi: at-least-once đơn giản và không mất dữ liệu, nhưng đẩy trách nhiệm idempotent sang sink. Exactly-once cần thêm cơ chế giao dịch phức tạp hơn.
- Một quyết định nhỏ khác: kiểm `msg.value is not None` trước khi đọc payload, vì tombstone có value là `None`.
- `append_corrupted` được định nghĩa là `append_corrupted = append_sha256 != golden_sha256`. Theo định nghĩa này, baseline append cũng lệch golden, nên phần lỗi do replay được tách riêng bằng `replay_extra_rows`.

Về mô phỏng và production: LSN, slot, heartbeat và tombstone là khái niệm có thật trong Postgres/Debezium/Kafka. Tuy vậy engine chỉ mô phỏng chúng bằng SQLite và list Python, nên số byte và thời gian không phản ánh hệ thống thật.

## 5. Khó khăn và cách xử lý

Lần chạy đầu của test edge có một test fail: `test_tombstone_only_batch_does_not_crash_consumer` với `assert 0 == 1`.

- Tái hiện: một batch chỉ có một tombstone (`value=None`), gọi `consume_batch_with_sink`, kết quả trả về 0 thay vì 1.
- Nguyên nhân: bản đầu dùng `continue` để bỏ qua tombstone nên không tăng `processed`.
- Sửa: tombstone vẫn được tính là đã consume (tăng `processed`, offset vẫn tiến) nhưng không ghi gì vào sink.
- Kiểm tra lại: chạy lại cả hai bộ test, kết quả 10 passed và 18 passed, rồi lưu lại hai log.

Test M1–M5 trong autograder đã qua từ trước, nên lỗi này chỉ lộ ra ở test edge. Bài học rút ra là cần chạy cả bộ test edge, không chỉ test milestone.

## 6. Tự đánh giá và sử dụng AI

Tự đánh giá : 5 tiêu chí đều đạt dựa trên log đã lưu, gồm M1 (15), M2 (20), M3 (35), M4 (15), M5 (15). M3 đạt đủ hai tiêu chí crash/replay. Chưa có phần nào không đạt theo test hiện có. Hạn chế đã biết: M5 không kiểm việc xóa field, và M4 chỉ mô phỏng WAL bằng tổng byte.

Sử dụng AI: Dùng Claude Code để hỗ trợ viết 7 hàm trong `lab/src/template.py`, chạy test và lưu log, cũng như soạn bản nháp báo cáo này từ số liệu chạy thật. Việc dùng AI hỗ trợ viết báo cáo đã được trao đổi và đồng ý với TA. Phần kiểm chứng được thực hiện bằng cách chạy lại các lệnh test và `check_frozen.py`, đối chiếu số liệu trong báo cáo với log trong `lab/results/`, và đọc lại từng hàm để giải thích được khi vấn đáp. Không có kết quả test nào bị sửa tay.

## 7. Tài liệu tham khảo

Không dùng nguồn ngoài. Chỉ dùng tài liệu trong repo: `docs/student_guide.md`, `docs/exercises.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md` và `lab/src/pipeline_engine.py`.
