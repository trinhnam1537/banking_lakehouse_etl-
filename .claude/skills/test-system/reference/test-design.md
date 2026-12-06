# Kỹ thuật thiết kế test dữ liệu cho FinGraph (tài liệu tham khảo của agent tester)

Mục tiêu của test dữ liệu khác test phần mềm: lỗi nguy hiểm nhất **không làm job đỏ**. Job SUCCEEDED với 0 dòng,
với dòng trùng, hay với đồ thị cũ, đều trông "xanh". Mỗi case phải trả lời: *nếu lỗi này xảy ra, con số nào lệch,
và ai nhìn thấy nó đầu tiên?* (agent trả lời sai, RM nhận gợi ý sai, kiểm toán hỏi "tại ngày D").

---

## 1. Kỹ thuật chung

| Kỹ thuật | Áp dụng ở FinGraph |
|---|---|
| Phân lớp tương đương + giá trị biên | Tham số trigger: `data_date` (hôm nay, quá khứ, tương lai, sai định dạng), `rebuild_from` (trước bản ghi đầu, giữa, sau bản ghi cuối), `timeout_minutes` (0, 1, trần profile, vượt trần) |
| Pairwise | Tổ hợp `action` × `dry_run` × `force` × entry bật/tắt: không cần mọi tổ hợp, cần mọi cặp |
| Bảng quyết định | Writer silver: (khoá mới / khoá có, hash đổi / không đổi, xoá ở nguồn) → I/U/D/bỏ qua |
| Chuyển trạng thái | Run: chưa chạy → khoá LOCK → RUNNING → SUCCEEDED/FAILED/TIMED_OUT → nhả khoá; khoá treo → hết hạn lease |
| Metamorphic | Chạy lại hai lần → kết quả giống hệt; đổi thứ tự file đầu vào → kết quả giống; thêm một dòng nguồn → đúng một node/cạnh thêm |
| Đối soát (reconciliation) | Đếm, tổng kiểm (sum/checksum cột tiền), và **diff khoá** hai phía |
| Bất biến (property-based) | Câu SQL phải trả 0 dòng (dòng vi phạm). Dễ đọc, dễ giải thích lỗi, rẻ |

## 2. Mẫu SQL (Athena, chỉ đọc)

Quy tắc chi phí: luôn tổng hợp hoặc `LIMIT`; bảng giao dịch thô phải lọc phân vùng; workgroup có trần 10 GB/truy vấn.

**Đếm hai phía, in khoá lệch (không chỉ tổng):**
```sql
WITH s AS (SELECT CAST(client_id AS varchar) k FROM silver_berka.client),
     g AS (SELECT regexp_extract(natural_key, 'client_id=([^|]*)', 1) k
           FROM track_a_onto.entity WHERE class_iri = 'fin:Customer' AND source_system = 'berka')
SELECT 'thieu_tren_do_thi' phia, k FROM s EXCEPT SELECT 'thieu_tren_do_thi', k FROM g
UNION ALL
SELECT 'thua_tren_do_thi', k FROM g EXCEPT SELECT 'thua_tren_do_thi', k FROM s
LIMIT 20
```

**Tổng kiểm cột tiền (bắt mất dòng lẫn sai giá trị):**
```sql
SELECT count(*) n, sum(amount) tong, sum(CAST(amount AS decimal(18,2)) * (account_id % 97)) checksum
FROM silver_berka.loan
```

**Idempotency bằng Iceberg time travel** (so hai snapshot của cùng bảng sau hai lần chạy):
```sql
SELECT count(*) FROM (
  SELECT * FROM track_a_onto.triple FOR VERSION AS OF <snapshot_1>
  EXCEPT SELECT * FROM track_a_onto.triple FOR VERSION AS OF <snapshot_2>)
-- lấy snapshot_id: SELECT snapshot_id, committed_at FROM "track_a_onto"."triple$snapshots" ORDER BY committed_at DESC LIMIT 2
```
(Cột `recorded_at`, `run_id` đổi mỗi lần chạy: loại khỏi phép so.)

**Point-in-time (bitemporal):**
```sql
-- Khách X giữ gì tại ngày D: chỉ cạnh còn hiệu lực tại D
SELECT p.class_iri FROM track_a_onto.triple h
JOIN track_a_onto.triple o ON o.subject_uid = h.object_uid AND o.predicate_iri = 'fin:ofProduct'
JOIN track_a_onto.entity p ON p.uid = o.object_uid
WHERE h.subject_uid = '<uid>' AND h.predicate_iri = 'fin:hasHolding'
  AND h.valid_from <= DATE '<D>' AND (h.valid_to IS NULL OR h.valid_to > DATE '<D>')
```

## 3. Danh mục rủi ro theo tầng

### Sourcing / landing
- Đổi `query` mà quên cột → landing thiếu cột, silver cast lỗi hay ra NULL hàng loạt (`max_cast_error_ratio`).
- CDC/watermark: bản ghi có `updated_at` đúng bằng watermark bị bỏ qua hoặc đọc hai lần.
- `target.dataset` đổi tên → silver đọc dataset cũ rỗng nhưng vẫn SUCCEEDED.
- Lịch: cron trong YAML khác lịch EventBridge do schedule-sync tạo; entry `enabled: false` vẫn còn lịch.

### Silver
- `duplicate_keys: warn` ở SCD2 → hai dòng cùng khoá cùng ngày → hai phiên bản hiện hành.
- `rebuild_from` nạp lại một khoảng: phiên bản sau khoảng đó phải mở lại đúng (`_rollback_from`).
- Xoá ở nguồn (D) phải đóng phiên bản, không xoá cứng.
- `min_rows` quá thấp so với thực tế → nguồn trả thiếu mà không ai biết.

### Ontology / KG (trọng tâm)

| Rủi ro | Cách bắt |
|---|---|
| uid không ổn định (đổi thứ tự khoá, ép kiểu khác: `2` vs `2.0`) | Dựng hai lần → tập uid giống hệt; uid Python (`ids.make_uid`) = uid Spark cho cùng khoá |
| Node "gộp" sai do khoá silver trùng | `count(*) = count(DISTINCT uid)`; silver `duplicate_keys: fail` cho bảng nguồn node |
| Cạnh mồ côi | `NOT EXISTS` subject/object trong entity |
| Predicate/lớp ngoài TBox | Tập DISTINCT trên đồ thị ⊆ TBox JSON |
| Ràng buộc bản số (cardinality) | Mỗi tài khoản Berka có **đúng một** OWNER (`holdsAccount`); mỗi `ProductHolding` có đúng một `ofProduct`. SQL `GROUP BY object_uid HAVING count(*) <> 1` |
| Miền/đích sai | `holdsAccount` phải đi từ `fin:Customer` tới `fin:Account`: join entity hai đầu, đếm lớp khác |
| Bitemporal sai | `valid_to < valid_from`; `valid_from` tương lai; cạnh thiếu ngày ngoài `TIMELESS` |
| Rò rỉ tương lai vào model | `product_transition` chỉ dùng holding có `valid_from < VALID_START` |
| Closure sai | Số khách giữ `fin:CreditProduct` qua closure = hợp số khách giữ các lớp con (Loan, các thẻ); không chu trình; độ sâu ≤ 6 |
| same_as sai | Không tự trỏ; uid_a < uid_b; confidence ≥ 0.9; chỉ cặp nguồn cho phép; không bắc cầu ngầm (A~B, B~C không suy ra A~C nếu chưa duyệt) |
| Đồ thị cũ | `max(recorded_at)` của entity ≥ `max(committed_at)` snapshot silver nguồn |
| Câu hỏi năng lực | Mỗi CQ có `answer_sql`: kết quả từ gold/silver = kết quả từ đồ thị cho vài khách mẫu |
| Neptune lệch | Số đỉnh/cạnh vùng AML trên Neptune = bản xuất từ `track_a_onto` (`export_neptune`) |
| Trích dẫn của agent | Mọi `triple_id` agent trích phải tồn tại trong `triple` (grounding) |
| PII trên đồ thị | Nhãn/thuộc tính không chứa họ tên, ngày sinh đầy đủ; analyst không đọc `natural_key` nếu LF chặn |

### Orchestrator / deploy
- Event thiếu `job_id`, `job_id` không có trong `job_config`, entry tắt → từ chối có lý do, không gọi SFN.
- Hai run cùng entry → lần sau bị LOCK; lease hết hạn (timeout + 10 phút) thì nhả.
- `--ETL_RELEASE` ghim SHA lúc trigger; deploy giữa chừng không đổi code của run đang chạy.
- Entry bị xoá khỏi repo → `config-sync` đặt `enabled=false` (không xoá item).
Test offline dùng moto và `Trigger(...)` với client giả như `tests/orchestrator/`; live chỉ `action=validate`.

### Recsys / gợi ý
- Gợi ý sản phẩm khách đang giữ (SHACL `eligibility.shacl.ttl`).
- Số gợi ý mỗi khách ≠ k; khách không đủ điều kiện vẫn có gợi ý.
- Node `fin:Recommendation` trên đồ thị ≠ số dòng `reco_topk*` ở gold.

### Phân quyền (Lake Formation, cần MFA, thường là case thủ công hoặc live)
- Persona analyst `SELECT birth_date` → bị từ chối hoặc NULL.
- Persona `client_2` đọc `reco_topk_berka` → chỉ dòng `client_id = 2`.

## 4. Khuôn case thủ công

Case thủ công vẫn phải **đo được**: lệnh cụ thể, persona cụ thể, kết quả mong đợi bằng con số hoặc thông báo lỗi
cụ thể, và chỗ ghi bằng chứng (ảnh Console, output lệnh dán vào báo cáo).

## 5. Thứ tự ưu tiên khi thời gian có hạn

1. KG: uid duy nhất, không mồ côi, đối soát silver ↔ đồ thị, đồ thị không cũ.
2. Đối soát count nguồn → silver cho bảng nguồn của đồ thị.
3. SCD2 corebank (nguồn thời gian của đồ thị).
4. Phân quyền PII và lọc dòng khách.
5. Tham số trigger và khoá.
6. Còn lại.
